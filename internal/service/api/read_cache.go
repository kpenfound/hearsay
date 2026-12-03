package api

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

const readCacheEntries = 128
const readCacheBytes = 8 << 20
const readParticipant = "api-reads"

type readRequest struct {
	Caller         Caller
	Name           string
	Args           json.RawMessage
	redactionEpoch uint64
}

type readEntry struct {
	key     string
	request readRequest
	body    []byte
	audit   []byte
	stamp   authorization.Stamp
	fresh   bool
	bytes   int
}

type readBank struct {
	order *list.List
	items map[string]*list.Element
	bytes int
}

func newReadBank() *readBank {
	return &readBank{order: list.New(), items: map[string]*list.Element{}}
}

func (b *readBank) put(e readEntry) {
	raw, _ := json.Marshal(e.request)
	e.bytes = len(raw) + len(e.body) + len(e.audit) + len(e.key) + 256
	if old := b.items[e.key]; old != nil {
		b.bytes -= old.Value.(readEntry).bytes
		b.order.Remove(old)
		delete(b.items, e.key)
	}
	if e.bytes > readCacheBytes {
		return
	}
	b.items[e.key] = b.order.PushFront(e)
	b.bytes += e.bytes
	for b.order.Len() > readCacheEntries || b.bytes > readCacheBytes {
		old := b.order.Back()
		value := old.Value.(readEntry)
		delete(b.items, value.key)
		b.bytes -= value.bytes
		b.order.Remove(old)
	}
}

func (b *readBank) discardRedacted(epoch uint64) {
	for key, el := range b.items {
		e := el.Value.(readEntry)
		if e.request.redactionEpoch < epoch {
			delete(b.items, key)
			b.order.Remove(el)
			b.bytes -= e.bytes
		}
	}
}

type readCache struct {
	mu               sync.Mutex
	enabled          bool
	current          *readBank
	prepared         *readBank
	preparation      control.Assignment
	published        control.PublishGeneration
	hits, misses     uint64
	redactionEpoch   uint64
	revision         uint64
	preparedRevision uint64
}

type readVersion struct {
	publication control.PublishGeneration
	revision    uint64
}

func (c *readCache) discardRedacted(epoch uint64) {
	c.redactionEpoch = max(c.redactionEpoch, epoch)
	c.current.discardRedacted(c.redactionEpoch)
	if c.prepared != nil {
		c.prepared.discardRedacted(c.redactionEpoch)
	}
}

func (c *Calls) invalidateContent(ctx context.Context) error {
	current, err := control.Read[bool](ctx, c.security.Backend, "read_content", control.Current)
	if err != nil {
		return err
	}
	_, err = control.Put(ctx, c.security.Backend, "read_content", control.Current, current.Version, 0, true)
	if !errors.Is(err, inbox.ErrConflict) {
		return err
	}
	later, readErr := control.Read[bool](ctx, c.security.Backend, "read_content", control.Current)
	if readErr != nil {
		return readErr
	}
	if later.Version <= current.Version {
		return err
	}
	return nil
}

func newReadCache() *readCache { return &readCache{current: newReadBank()} }

func normalizeRead(caller Caller, name string, args []byte) (readRequest, string, error) {
	if len(args) > MaxRequest {
		return readRequest{}, "", fail(413, "the request body is over %d bytes", MaxRequest)
	}
	if len(bytes.TrimSpace(args)) == 0 {
		args = []byte(`{}`)
	}
	dec := json.NewDecoder(bytes.NewReader(args))
	var fields map[string]json.RawMessage
	if err := dec.Decode(&fields); err != nil || fields == nil {
		return readRequest{}, "", fail(400, "the arguments must be one JSON object")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return readRequest{}, "", fail(400, "the arguments must be one JSON object")
	}
	var raw bytes.Buffer
	if err := json.Compact(&raw, args); err != nil {
		return readRequest{}, "", err
	}
	caller.SessionSource = ""
	r := readRequest{Caller: caller, Name: name, Args: raw.Bytes()}
	encoded, err := json.Marshal(r)
	if err != nil {
		return readRequest{}, "", err
	}
	sum := sha256.Sum256(encoded)
	return r, hex.EncodeToString(sum[:]), nil
}

// ReadProjectionStatus reports bounded local retention and hit counters without IO.
type ReadProjectionStatus struct {
	Entries         int                       `json:"entries"`
	Bytes           int                       `json:"bytes"`
	PreparedEntries int                       `json:"prepared_entries"`
	PreparedBytes   int                       `json:"prepared_bytes"`
	EntryLimit      int                       `json:"entry_limit"`
	ByteLimit       int                       `json:"byte_limit"`
	Hits            uint64                    `json:"hits"`
	Misses          uint64                    `json:"misses"`
	Generation      control.PublishGeneration `json:"generation"`
}

// ReadProjectionStatus reads this process's disposable cache accounting.
func (c *Calls) ReadProjectionStatus() ReadProjectionStatus {
	c.cache.mu.Lock()
	defer c.cache.mu.Unlock()
	s := ReadProjectionStatus{Entries: c.cache.current.order.Len(), Bytes: c.cache.current.bytes, EntryLimit: readCacheEntries, ByteLimit: readCacheBytes, Hits: c.cache.hits, Misses: c.cache.misses, Generation: c.cache.published}
	if c.cache.prepared != nil {
		s.PreparedEntries = c.cache.prepared.order.Len()
		s.PreparedBytes = c.cache.prepared.bytes
	}
	return s
}

type readEvaluation struct {
	refresh    bool
	deferAudit bool
	audit      []byte
}
type readEvaluationKey struct{}

// EnableReadProjections registers bounded refresh work before serving requests.
// Call RunReadProjections to execute admissions and discard invalidated content.
func (c *Calls) EnableReadProjections(ctx context.Context) error {
	if c.security == nil {
		return errAuthority
	}
	if err := control.Register(ctx, c.security.Backend, control.Participant{Name: readParticipant, Stage: control.Projection}); err != nil {
		return err
	}
	pub, err := control.Read[control.PublishGeneration](ctx, c.security.Backend, control.Generations, control.Current)
	if err != nil {
		return err
	}
	c.cache.mu.Lock()
	c.cache.enabled = true
	c.cache.published = pub.Value
	c.cache.mu.Unlock()
	return nil
}

// RunReadProjections owns refresh and invalidation waits until cancellation.
func (c *Calls) RunReadProjections(ctx context.Context) error {
	if c.security == nil {
		return errAuthority
	}
	return service.RunAll(ctx, map[string]service.RunFunc{
		"read preparation": func(ctx context.Context) error {
			return control.RunParticipant(ctx, c.security.Backend, readParticipant, []control.Stage{control.Projection}, service.ObserveStage(ctx, c.prepareReads))
		},
		"read invalidation": c.invalidateReads,
	})
}

func (c *Calls) runReadProjectionService(ctx context.Context, local *service.Readiness) {
	runProjectionService(ctx, "read", c.RunReadProjections, c.EnableReadProjections, func() { c.cache.clear(true) }, local.ReadProjectionResult)
}

func runProjectionService(ctx context.Context, name string, run service.RunFunc, enable func(context.Context) error, clear func(), report func(error)) {
	for ctx.Err() == nil {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		clear()
		report(err)
		telemetry.Logger(ctx).ErrorContext(ctx, "projection service stopped", "projection", name, "error", err)
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			if err := enable(ctx); err != nil {
				continue
			}
			report(nil)
			break
		}
	}
}

func (c *Calls) invalidateReads(ctx context.Context) error {
	var stamp authorization.Stamp
	for ctx.Err() == nil {
		next, err := c.security.Wait(ctx, stamp)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				continue
			}
			c.cache.clear(true)
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		stamp = next
		c.cache.mu.Lock()
		c.cache.discardRedacted(stamp.RedactionEpoch)
		for _, el := range c.cache.current.items {
			e := el.Value.(readEntry)
			if e.stamp != stamp && e.stamp.Epoch <= stamp.Epoch {
				c.cache.current.bytes -= len(e.body) + len(e.audit)
				e.bytes -= len(e.body) + len(e.audit)
				e.body, e.audit = nil, nil
				el.Value = e
			}
		}
		if c.cache.prepared != nil && c.cache.preparation.InvalidationVersion < stamp.Epoch {
			c.cache.prepared = nil
		}
		c.cache.mu.Unlock()
	}
	return nil
}

func (c *readCache) clear(requests bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if requests {
		c.current = newReadBank()
	}
	c.prepared = nil
}

func (c *Calls) readGeneration(ctx context.Context, stamp authorization.Stamp) (readVersion, error) {
	pub, err := control.Read[control.PublishGeneration](ctx, c.security.Backend, control.Generations, control.Current)
	if err != nil {
		return readVersion{}, err
	}
	revision, err := control.Read[bool](ctx, c.security.Backend, "read_content", control.Current)
	if err != nil {
		return readVersion{}, err
	}
	c.cache.mu.Lock()
	defer c.cache.mu.Unlock()
	c.cache.discardRedacted(stamp.RedactionEpoch)
	if stamp.RedactionEpoch < c.cache.redactionEpoch {
		return readVersion{}, errAuthority
	}
	if c.cache.published != pub.Value || c.cache.revision != revision.Version {
		if c.cache.prepared != nil && c.cache.preparation.InvalidationVersion == stamp.Epoch && c.cache.preparedRevision == revision.Version && c.cache.preparation.Generation == pub.Value.Generation && c.cache.preparation.WindowID == pub.Value.WindowID && c.cache.preparation.Fence == pub.Value.Fence {
			c.cache.current = c.cache.prepared
		} else {
			for _, el := range c.cache.current.items {
				e := el.Value.(readEntry)
				c.cache.current.bytes -= len(e.body) + len(e.audit)
				e.bytes -= len(e.body) + len(e.audit)
				e.body, e.audit = nil, nil
				el.Value = e
			}
		}
		c.cache.prepared = nil
		c.cache.published = pub.Value
		c.cache.revision = revision.Version
	}
	return readVersion{publication: pub.Value, revision: revision.Version}, nil
}

func (c *Calls) prepareReads(ctx context.Context, a control.Assignment) (control.StageResult, error) {
	return c.prepareProjection(ctx,
		func(ctx context.Context) error { return c.refreshReads(ctx, a) },
		func(context.Context) error { c.cache.clear(false); return nil })
}

const projectionAttempts = 3

func (c *Calls) prepareProjection(ctx context.Context, refresh, withhold func(context.Context) error) (control.StageResult, error) {
	for attempt := 1; ; attempt++ {
		_, untrusted := c.security.Snapshot(ctx)
		err := refresh(ctx)
		if err == nil {
			return control.StageResult{Complete: true}, nil
		}
		if !errors.Is(err, errAuthority) && !errors.Is(err, authorization.ErrUnsafe) {
			return control.StageResult{}, err
		}
		pending, pendingErr := c.security.Pending(ctx)
		if pendingErr != nil {
			return control.StageResult{}, errors.Join(err, pendingErr)
		}
		if len(pending) != 0 {
			policy := slices.ContainsFunc(pending, func(f authorization.Fence) bool { return f.Kind == authorization.Policy })
			if untrusted == nil || policy {
				return control.StageResult{}, err
			}
			if err := withhold(ctx); err != nil {
				return control.StageResult{}, err
			}
			return control.StageResult{Complete: true, Code: "withheld"}, nil
		}
		if attempt == projectionAttempts {
			return control.StageResult{}, err
		}
	}
}

func (c *Calls) refreshReads(ctx context.Context, a control.Assignment) error {
	stamp, err := c.security.Snapshot(ctx)
	if err != nil {
		return err
	}
	permit, err := c.security.MutateAt(ctx, stamp)
	if err != nil {
		return err
	}
	defer func() { _ = releaseReadPermit(ctx, permit) }()
	version, err := c.readGeneration(ctx, stamp)
	if err != nil {
		return err
	}
	c.cache.clear(false)
	c.cache.mu.Lock()
	requests := make([]readRequest, 0, c.cache.current.order.Len())
	for el := c.cache.current.order.Front(); el != nil; el = el.Next() {
		requests = append(requests, el.Value.(readEntry).request)
	}
	c.cache.mu.Unlock()
	bank := newReadBank()
	for _, request := range requests {
		if err := control.Check(ctx); err != nil {
			return err
		}
		evaluation := &readEvaluation{refresh: true}
		body, err := c.Call(context.WithValue(ctx, readEvaluationKey{}, evaluation), request.Caller, request.Name, request.Args)
		if err != nil {
			var refusal *Error
			if errors.As(err, &refusal) && refusal.Status >= 400 && refusal.Status < 500 {
				continue
			}
			return fmt.Errorf("refreshing read projection: %w", err)
		}
		_, key, err := normalizeRead(request.Caller, request.Name, request.Args)
		if err != nil {
			return err
		}
		bank.put(readEntry{key: key, request: request, body: body, audit: evaluation.audit, stamp: stamp})
	}
	if err := control.Check(ctx); err != nil {
		return err
	}
	current, err := c.security.Snapshot(ctx)
	if err != nil || current != stamp {
		return errAuthority
	}
	revision, err := control.Read[bool](ctx, c.security.Backend, "read_content", control.Current)
	if err != nil || revision.Version != version.revision {
		return errAuthority
	}
	c.cache.mu.Lock()
	if stamp.RedactionEpoch < c.cache.redactionEpoch {
		c.cache.mu.Unlock()
		return errAuthority
	}
	c.cache.prepared, c.cache.preparation = bank, a
	c.cache.preparedRevision = version.revision
	c.cache.preparation.InvalidationVersion = stamp.Epoch
	c.cache.mu.Unlock()
	if err := releaseReadPermit(ctx, permit); err != nil {
		c.cache.clear(false)
		return err
	}
	return nil
}

func releaseReadPermit(ctx context.Context, permit *authorization.Permit) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return permit.Release(cleanup)
}

func readFreshness(body []byte, pub control.PublishGeneration, fresh bool) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, err
	}
	origin := "completed_window"
	if fresh {
		origin = "authoritative_read"
	}
	age := int64(0)
	if !pub.CompletedAt.IsZero() {
		age = max(0, int64(time.Since(pub.CompletedAt).Seconds()))
	}
	meta, err := json.Marshal(struct {
		Generation  uint64    `json:"generation"`
		CompletedAt time.Time `json:"completed_at"`
		Age         int64     `json:"age_seconds"`
		Origin      string    `json:"origin"`
	}{pub.Generation, pub.CompletedAt, age, origin})
	if err != nil {
		return nil, err
	}
	fields["freshness"] = meta
	return json.Marshal(fields)
}

func (c *Calls) reusableRead(ctx context.Context, caller Caller, name string, args []byte, stamp authorization.Stamp) (readRequest, string, readVersion, []byte, error) {
	request, key, err := normalizeRead(caller, name, args)
	if err != nil {
		return request, key, readVersion{}, nil, err
	}
	pub, err := c.readGeneration(ctx, stamp)
	if err != nil {
		return request, key, pub, nil, errAuthority
	}
	c.cache.mu.Lock()
	el := c.cache.current.items[key]
	var entry readEntry
	if el != nil {
		entry = el.Value.(readEntry)
	}
	hit := entry.body != nil && entry.stamp == stamp
	if hit {
		c.cache.hits++
		c.cache.current.order.MoveToFront(el)
	} else {
		c.cache.misses++
	}
	c.cache.mu.Unlock()
	if !hit {
		return request, key, pub, nil, nil
	}
	body, err := readFreshness(entry.body, pub.publication, entry.fresh)
	if err != nil {
		return request, key, pub, nil, errInternal
	}
	if err := c.commitReadAudit(ctx, caller, entry.audit, body); err != nil {
		return request, key, pub, nil, auditRefusal(ctx, name, err)
	}
	current, err := c.security.Snapshot(ctx)
	if err != nil || current != stamp {
		return request, key, pub, nil, errAuthority
	}
	return request, key, pub, body, nil
}

func (c *Calls) commitReadAudit(ctx context.Context, caller Caller, raw, body []byte) error {
	if len(raw) == 0 {
		return nil
	}
	var record AuditRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	if record.Call == "get_bundle" {
		sum := sha256.Sum256(body)
		record.Bundle = "sha256:" + hex.EncodeToString(sum[:])
	}
	return c.appendAudit(context.WithValue(ctx, readEvaluationKey{}, &readEvaluation{}), caller, record)
}

func (c *Calls) retainRead(ctx context.Context, entry readEntry, pub readVersion) error {
	permit, err := c.security.MutateAt(ctx, entry.stamp)
	if err != nil {
		return errAuthority
	}
	entry.request.redactionEpoch = entry.stamp.RedactionEpoch
	c.cache.mu.Lock()
	if entry.stamp.RedactionEpoch >= c.cache.redactionEpoch && c.cache.published == pub.publication && c.cache.revision == pub.revision {
		c.cache.current.put(entry)
	}
	c.cache.mu.Unlock()
	if err := releaseReadPermit(ctx, permit); err != nil {
		c.cache.clear(true)
		return errors.Join(errAuthority, err)
	}
	return nil
}
