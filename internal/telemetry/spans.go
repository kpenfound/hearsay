package telemetry

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ServiceName is the service.name every span is exported under.
const ServiceName = "hearsay"

// Span is one action Hearsay took. Attributes say who acted and what
// happened, in ids, counts and outcomes: never a record's text, a summary,
// a search query or the contents of a result.
type Span struct {
	Name       string
	Trace      Trace
	ID         string
	Start      time.Time
	End        time.Time
	Attributes map[string]string
}

// Trace places a span: the trace it belongs to and the span it is under.
type Trace struct {
	ID     string
	Parent string
}

// Sink is where spans go.
type Sink interface {
	Emit(Span)
}

type discard struct{}

func (discard) Emit(Span) {}

// Discard is a Sink that keeps nothing.
var Discard Sink = discard{}

// Int formats a count as an attribute value.
func Int[T ~int | ~int64](n T) string { return strconv.FormatInt(int64(n), 10) }

// NewID returns a random hex id of n bytes.
func NewID(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var traceparent = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$`)

// TraceHeader is the W3C header a caller names its trace and span in.
const TraceHeader = "traceparent"

// ParseTrace reads a traceparent header. Without a valid one it starts a
// new trace, so every span has one.
func ParseTrace(header string) Trace {
	m := traceparent.FindStringSubmatch(strings.TrimSpace(header))
	if m == nil || m[1] == strings.Repeat("0", 32) || m[2] == strings.Repeat("0", 16) {
		return Trace{ID: NewID(16)}
	}
	return Trace{ID: m[1], Parent: m[2]}
}

// Header formats the traceparent a callee places its spans under.
func (t Trace) Header(spanID string) string { return "00-" + t.ID + "-" + spanID + "-01" }

// Under returns the trace position of a span's children.
func (s Span) Under() Trace { return Trace{ID: s.Trace.ID, Parent: s.ID} }

// Exporter batches spans in memory and posts them to an OTLP/HTTP
// collector. A collector that cannot be reached delays nothing: spans wait
// in a bounded buffer and the oldest are dropped when it is full.
type Exporter struct {
	endpoint string
	http     *http.Client
	every    time.Duration

	mu      sync.Mutex
	pending []Span
}

const maxBuffered = 8192

// NewExporter returns an exporter for the collector at endpoint, whose
// traces are posted to <endpoint>/v1/traces.
func NewExporter(endpoint string, every time.Duration) *Exporter {
	return &Exporter{endpoint: strings.TrimRight(endpoint, "/") + "/v1/traces", http: &http.Client{Timeout: 10 * time.Second}, every: every}
}

// Emit queues a span for the next batch.
func (e *Exporter) Emit(s Span) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.pending) >= maxBuffered {
		e.pending = e.pending[1:]
	}
	e.pending = append(e.pending, s)
}

// Run sends batches until ctx is done, then sends what is left.
func (e *Exporter) Run(ctx context.Context) {
	log := Logger(ctx)
	tick := time.NewTicker(e.every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := e.flush(last); err != nil {
				log.WarnContext(last, "spans were not exported at shutdown", "error", err.Error())
			}
			return
		case <-tick.C:
			if err := e.flush(ctx); err != nil {
				log.DebugContext(ctx, "spans were not exported", "error", err.Error())
			}
		}
	}
}

func (e *Exporter) flush(ctx context.Context) error {
	e.mu.Lock()
	batch := e.pending
	e.pending = nil
	e.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}
	if err := e.send(ctx, batch); err != nil {
		e.mu.Lock()
		e.pending = append(batch, e.pending...)
		if over := len(e.pending) - maxBuffered; over > 0 {
			e.pending = e.pending[over:]
		}
		e.mu.Unlock()
		return err
	}
	return nil
}

type otlpValue struct {
	StringValue string `json:"stringValue"`
}

type otlpAttribute struct {
	Key   string    `json:"key"`
	Value otlpValue `json:"value"`
}

type otlpSpan struct {
	TraceID           string          `json:"traceId"`
	SpanID            string          `json:"spanId"`
	ParentSpanID      string          `json:"parentSpanId,omitempty"`
	Name              string          `json:"name"`
	Kind              int             `json:"kind"`
	StartTimeUnixNano string          `json:"startTimeUnixNano"`
	EndTimeUnixNano   string          `json:"endTimeUnixNano"`
	Attributes        []otlpAttribute `json:"attributes"`
}

func encode(batch []Span) ([]byte, error) {
	spans := make([]otlpSpan, len(batch))
	for i, s := range batch {
		keys := make([]string, 0, len(s.Attributes))
		for k := range s.Attributes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		attrs := make([]otlpAttribute, len(keys))
		for j, k := range keys {
			attrs[j] = otlpAttribute{Key: k, Value: otlpValue{StringValue: s.Attributes[k]}}
		}
		spans[i] = otlpSpan{TraceID: s.Trace.ID, SpanID: s.ID, ParentSpanID: s.Trace.Parent, Name: s.Name, Kind: 2,
			StartTimeUnixNano: strconv.FormatInt(s.Start.UnixNano(), 10), EndTimeUnixNano: strconv.FormatInt(s.End.UnixNano(), 10), Attributes: attrs}
	}
	return json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": []otlpAttribute{{Key: "service.name", Value: otlpValue{StringValue: ServiceName}}}},
		"scopeSpans": []any{map[string]any{"scope": map[string]string{"name": ServiceName}, "spans": spans}},
	}}})
}

func (e *Exporter) send(ctx context.Context, batch []Span) error {
	body, err := encode(batch)
	if err != nil {
		return fmt.Errorf("encoding spans: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("building the export request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.http.Do(req)
	if err != nil {
		return fmt.Errorf("posting spans to the collector: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("the collector answered HTTP %d", resp.StatusCode)
	}
	return nil
}
