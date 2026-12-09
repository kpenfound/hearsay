// Package journey holds the journeys: tests that run the built service and
// distiller against Postgres and drive them only through the hooks, the API
// and the command line, with stand-ins for the model and the collector.
package journey

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/api"
	"github.com/kpenfound/hearsay/internal/cli"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/distill"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/store"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

const (
	ownerToken = "owner-token-for-journeys"
	osmiaToken = "osmia-token-for-journeys"
	kernToken  = "kern-token-for-journeys-"
	bound      = 20 * time.Second
)

// modelCall is one request the model stand-in received, as JSON.
type modelCall struct {
	Model          string `json:"model"`
	MaxTokens      int    `json:"max_tokens"`
	ResponseFormat struct {
		Type       string `json:"type"`
		JSONSchema struct {
			Schema map[string]any `json:"schema"`
		} `json:"json_schema"`
	} `json:"response_format"`
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

func (c modelCall) user() string {
	for _, m := range c.Messages {
		if m.Role == "user" {
			return m.Content
		}
	}
	return ""
}

// reply is what the model stand-in answers one request with.
type reply struct {
	status  int
	content string
	finish  string
	model   string
}

func answer(summary, outcome string, questions ...string) reply {
	if questions == nil {
		questions = []string{}
	}
	content, _ := json.Marshal(map[string]any{"summary": summary, "outcome": outcome, "open_questions": questions})
	return reply{content: string(content)}
}

type model struct {
	mu     sync.Mutex
	calls  []modelCall
	script func(modelCall) reply
}

func (m *model) on(script func(modelCall) reply) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.script = script
}

func (m *model) received() []modelCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]modelCall(nil), m.calls...)
}

func (m *model) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var call modelCall
	if r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&call) != nil {
		http.Error(w, "not a chat completion", http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.calls = append(m.calls, call)
	script := m.script
	m.mu.Unlock()
	out := script(call)
	if out.status != 0 && out.status != http.StatusOK {
		http.Error(w, "the stand-in refuses", out.status)
		return
	}
	if out.finish == "" {
		out.finish = "stop"
	}
	if out.model == "" {
		out.model = call.Model
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"model":   out.model,
		"choices": []any{map[string]any{"finish_reason": out.finish, "message": map[string]string{"role": "assistant", "content": out.content}}},
		"usage":   map[string]int{"prompt_tokens": len(call.user()) / 4, "completion_tokens": len(out.content) / 4},
	})
}

// exported is one span the collector stand-in received.
type exported struct {
	Service string
	Name    string
	TraceID string
	Parent  string
	Attrs   map[string]string
}

type collector struct {
	mu    sync.Mutex
	spans []exported
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []struct {
					Key   string `json:"key"`
					Value struct {
						StringValue string `json:"stringValue"`
					} `json:"value"`
				} `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Spans []struct {
					TraceID      string `json:"traceId"`
					ParentSpanID string `json:"parentSpanId"`
					Name         string `json:"name"`
					Attributes   []struct {
						Key   string `json:"key"`
						Value struct {
							StringValue string `json:"stringValue"`
						} `json:"value"`
					} `json:"attributes"`
				} `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	if r.URL.Path != "/v1/traces" || json.NewDecoder(r.Body).Decode(&body) != nil {
		http.Error(w, "not an OTLP trace export", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rs := range body.ResourceSpans {
		service := ""
		for _, a := range rs.Resource.Attributes {
			if a.Key == "service.name" {
				service = a.Value.StringValue
			}
		}
		for _, ss := range rs.ScopeSpans {
			for _, s := range ss.Spans {
				e := exported{Service: service, Name: s.Name, TraceID: s.TraceID, Parent: s.ParentSpanID, Attrs: map[string]string{}}
				for _, a := range s.Attributes {
					e.Attrs[a.Key] = a.Value.StringValue
				}
				c.spans = append(c.spans, e)
			}
		}
	}
	_, _ = w.Write([]byte("{}"))
}

func (c *collector) named(name string) []exported {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []exported
	for _, s := range c.spans {
		if s.Name == name {
			out = append(out, s)
		}
	}
	return out
}

// world is one running Hearsay: an API and a distiller on sources of their
// own, with the model and the collector replaced by stand-ins.
type world struct {
	t         *testing.T
	url       string
	work      string
	private   string
	owner     *client.Client
	osmia     *client.Client
	kern      *client.Client
	model     *model
	collector *collector
}

type options struct {
	contextTokens int
	attempts      int
}

func start(t *testing.T, opts options) *world {
	t.Helper()
	t.Parallel()
	databaseURL := os.Getenv("HEARSAY_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("HEARSAY_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithCancel(t.Context())
	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connecting to postgres: %v", err)
	}
	suffix := telemetry.NewID(4)
	w := &world{t: t, work: "work-" + suffix, private: "priv-" + suffix, model: &model{}, collector: &collector{}}
	w.model.on(func(modelCall) reply { return answer("The stand-in summarised the record.", "") })
	modelServer := httptest.NewServer(w.model)
	collectorServer := httptest.NewServer(w.collector)

	cfg := config.Default()
	cfg.Sources = map[string]config.Source{w.work: {Kind: config.KindWork}, w.private: {Kind: config.KindWork}}
	cfg.Agents = map[string]config.Agent{
		"osmia": {TokenEnv: "OSMIA_TOKEN", Reads: []string{w.work}, Posts: []string{w.work}},
		"kern":  {TokenEnv: "KERN_TOKEN", Reads: []string{w.work, w.private}, Posts: []string{w.private}},
	}
	cfg.Distill.URL, cfg.Distill.Model = modelServer.URL+"/v1", "stand-in-model"
	cfg.Distill.Quiet, cfg.Distill.MaxDelay = 0, 0
	cfg.Distill.Poll = config.Duration(10 * time.Millisecond)
	cfg.Distill.Timeout = config.Duration(5 * time.Second)
	if opts.contextTokens != 0 {
		cfg.Distill.ContextTokens = opts.contextTokens
	}
	if opts.attempts != 0 {
		cfg.Distill.Attempts = opts.attempts
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("the journey's configuration is invalid: %v", err)
	}
	tokens, err := cfg.Tokens(func(key string) (string, bool) {
		v, ok := map[string]string{"HEARSAY_OWNER_TOKEN": ownerToken, "OSMIA_TOKEN": osmiaToken, "KERN_TOKEN": kernToken}[key]
		return v, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	w.url = "http://" + listener.Addr().String()
	exporter := telemetry.NewExporter(collectorServer.URL, 10*time.Millisecond)
	logged := telemetry.WithLogger(ctx, telemetry.Logger(ctx).With("journey", t.Name()))
	st := store.New(pool)
	modelClient := &llm.Client{URL: cfg.Distill.URL, Model: cfg.Distill.Model, HTTP: &http.Client{}}

	var wg sync.WaitGroup
	run := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil && ctx.Err() == nil {
				t.Errorf("%s stopped: %v", name, err)
			}
		}()
	}
	run("the exporter", func() error { exporter.Run(logged); return nil })
	run("the api", func() error {
		return api.Run(logged, cfg, api.Deps{Store: st, Tokens: tokens, Spans: exporter, Ready: pool.Ping, Listener: listener})
	})
	run("the distiller", func() error {
		return distill.Run(logged, cfg, distill.Deps{Store: st, Model: modelClient, Endpoint: modelClient.Host(), Spans: exporter})
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		pool.Close()
		modelServer.Close()
		collectorServer.Close()
	})

	w.owner = &client.Client{URL: w.url, Token: ownerToken}
	w.osmia = &client.Client{URL: w.url, Token: osmiaToken}
	w.kern = &client.Client{URL: w.url, Token: kernToken}
	return w
}

func at(day, hour int) time.Time { return time.Date(2026, time.March, day, hour, 0, 0, 0, time.UTC) }

func (w *world) post(c *client.Client, source string, rec client.Record) client.PostResult {
	w.t.Helper()
	result, err := c.Post(w.t.Context(), source, rec)
	if err != nil {
		w.t.Fatalf("posting %s %s: %v", rec.Kind, rec.Project, err)
	}
	return result
}

func (w *world) eventually(what string, cond func() bool) {
	w.t.Helper()
	deadline := time.Now().Add(bound)
	for !cond() {
		if time.Now().After(deadline) {
			w.t.Fatalf("timed out after %s waiting for %s", bound, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (w *world) distilled(id string) client.Document {
	w.t.Helper()
	var doc client.Document
	w.eventually(id+" to be distilled", func() bool {
		var err error
		doc, err = w.owner.Document(w.t.Context(), id)
		return err == nil && doc.Distillation != nil && !doc.Pending
	})
	return doc
}

// raw posts a body to a hook as it is and returns the status and answer.
func (w *world) raw(token, source, body string) (int, string) {
	w.t.Helper()
	req, err := http.NewRequestWithContext(w.t.Context(), http.MethodPost, w.url+"/hooks/"+source, strings.NewReader(body))
	if err != nil {
		w.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

var (
	recordIDs = regexp.MustCompile(`l0:\d+`)
	stamps    = regexp.MustCompile(`\d{4}-\d{2}-\d{2} \d{2}:\d{2}Z`)
	durations = regexp.MustCompile(`\d+ ms`)
	loopback  = regexp.MustCompile(`127\.0\.0\.1:\d+`)
)

// cli runs the hearsay command as the owner and returns what it printed,
// with what varies between runs replaced: this world's source suffix, record
// numbers, durations, the stand-ins' ports, the prompt version, and every
// time that is not one the journey set.
func (w *world) cli(args ...string) string {
	w.t.Helper()
	var stdout, stderr bytes.Buffer
	err := cli.Run(w.t.Context(), cli.Invocation{Args: args, Stdout: &stdout, Stderr: &stderr, Getenv: func(key string) (string, bool) {
		v, ok := map[string]string{"HEARSAY_URL": w.url, "HEARSAY_OWNER_TOKEN": ownerToken}[key]
		return v, ok
	}})
	if err != nil {
		w.t.Fatalf("hearsay %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	out := strings.ReplaceAll(stdout.String(), strings.TrimPrefix(w.work, "work-"), "00000000")
	out = recordIDs.ReplaceAllString(out, "l0:N")
	out = durations.ReplaceAllString(out, "N ms")
	out = loopback.ReplaceAllString(out, "127.0.0.1:PORT")
	out = strings.ReplaceAll(out, distill.PromptVersion, "PROMPT")
	return stamps.ReplaceAllStringFunc(out, func(s string) string {
		if strings.HasPrefix(s, "2026-03-") {
			return s
		}
		return "<----- now ----->"
	})
}

// golden compares what a command printed with the reviewed file of that
// name. HEARSAY_UPDATE_GOLDEN=1 writes the files instead, for review.
func (w *world) golden(name, got string) {
	w.t.Helper()
	if os.Getenv("HEARSAY_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile("testdata/"+name, []byte(got), 0o644); err != nil {
			w.t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile("testdata/" + name)
	if err != nil {
		w.t.Fatalf("reading the expected output: %v\nthe command printed:\n%s", err, got)
	}
	if got != string(want) {
		w.t.Errorf("%s does not match.\n--- printed ---\n%s\n--- expected ---\n%s", name, got, want)
	}
}

func refused(t *testing.T, err error, status int, code string) {
	t.Helper()
	var refusal *client.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("got %v, want a refusal with status %d and code %s", err, status, code)
	}
	if refusal.Status != status || refusal.Code != code {
		t.Fatalf("refused with status %d and code %s (%s), want %d and %s", refusal.Status, refusal.Code, refusal.Message, status, code)
	}
}

func ids[T any](items []T, id func(T) string) string {
	parts := make([]string, len(items))
	for i, it := range items {
		parts[i] = id(it)
	}
	return fmt.Sprint(parts)
}
