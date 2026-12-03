//go:build integration

package api_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l1"
)

type heldReadInvalidation struct {
	inbox.Backend
	entered      chan struct{}
	resume       chan struct{}
	applied      chan struct{}
	first        sync.Once
	next         sync.Once
	preparing    atomic.Bool
	contentReads atomic.Uint64
	prepared     chan struct{}
	finish       chan struct{}
}

func (b *heldReadInvalidation) WaitState(ctx context.Context, namespace, key string, after uint64) (inbox.State, error) {
	if namespace == "authorization" {
		held := false
		b.first.Do(func() {
			held = true
			close(b.entered)
		})
		if held {
			select {
			case <-ctx.Done():
				return inbox.State{}, ctx.Err()
			case <-b.resume:
			}
		} else {
			b.next.Do(func() { close(b.applied) })
		}
	}
	return b.Backend.WaitState(ctx, namespace, key, after)
}

func (b *heldReadInvalidation) LoadState(ctx context.Context, namespace, key string) (inbox.State, error) {
	if namespace == "read_content" && b.preparing.Load() && b.contentReads.Add(1) == 2 {
		close(b.prepared)
		select {
		case <-ctx.Done():
			return inbox.State{}, ctx.Err()
		case <-b.finish:
		}
	}
	return b.Backend.LoadState(ctx, namespace, key)
}

func TestDeletionPurgesHotRequestsBeforeDelayedInvalidation(t *testing.T) {
	for _, when := range []string{"before preparation", "before publication"} {
		t.Run(when, func(t *testing.T) {
			w, activity := projectionWorld(t)
			value, _ := auditFixtures.Load(w.calls)
			fixture := value.(auditFixture)
			backend := fixture.backend
			held := &heldReadInvalidation{Backend: backend, entered: make(chan struct{}), resume: make(chan struct{}), applied: make(chan struct{})}
			if err := w.calls.WithAuthorization(t.Context(), held); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() { stopped <- w.calls.RunReadProjections(ctx) }()
			t.Cleanup(func() {
				cancel()
				if err := <-stopped; err != nil {
					t.Error(err)
				}
			})
			select {
			case <-held.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("invalidation did not reach its notification wait")
			}
			old := []struct {
				name string
				args map[string]any
			}{
				{"resolve", map[string]any{"text": "private retained query"}},
				{"search", map[string]any{"query": "private retained query", "scope": w.scope}},
				{"get_l1", map[string]any{"id": w.issue}},
			}
			for _, request := range old {
				w.http(t, kyle, request.name, request.args)
			}
			fence, err := backend.AcquireFence(t.Context(), "redaction-projection")
			if err != nil {
				t.Fatal(err)
			}
			var assignmentVersion, publicationVersion uint64
			prepare := func(generation uint64) control.Assignment {
				t.Helper()
				id := fmt.Sprintf("redaction-%d", generation)
				a := control.Assignment{ID: id, WindowID: id, Participant: "api-reads", Stage: control.Projection, Generation: generation, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
				current, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, assignmentVersion, fence, a)
				if err != nil {
					t.Fatal(err)
				}
				wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
				defer stop()
				completion, err := control.Wait[control.Completion](wait, backend, control.Completions, id, 0)
				if err != nil || !completion.Value.Complete {
					t.Fatalf("preparation = %+v, %v", completion, err)
				}
				assignmentVersion = current + 1
				return a
			}
			publish := func(a control.Assignment) {
				t.Helper()
				pub := control.PublishGeneration{WindowID: a.WindowID, Generation: a.Generation, Fence: fence, CompletedAt: time.Now().UTC()}
				current, err := control.Put(t.Context(), backend, control.Generations, control.Current, publicationVersion, fence, pub)
				if err != nil {
					t.Fatal(err)
				}
				publicationVersion = current
			}
			var a control.Assignment
			if when == "before publication" {
				a = prepare(1)
				if status := w.calls.ReadProjectionStatus(); status.PreparedEntries != len(old) {
					t.Fatalf("initial preparation = %+v", status)
				}
			}
			digest, err := fixture.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			fake := connector.NewFake(connector.SourceConfig{ID: w.src})
			event := fake.NewEvent(connector.KindTombstone, "deleted", " ")
			event.Payload.Target = w.project + "#12"
			adapter := ingress.Events(backend, connector.SourceConfig{ID: w.src, Containers: []string{"*"}}, connector.Descriptor{Kinds: []connector.Kind{connector.KindTombstone}}, func(string) error { return nil })
			adapter.Guard = safety.AdmissionGuard
			receipt, err := adapter.Accept(t.Context(), "source", "deleted", mustJSON(t, event))
			if err != nil {
				t.Fatal(err)
			}
			drainer := ingress.Drainer{Backend: backend, Writer: &ingress.PostgresWriter{Pool: w.pool}, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
			if result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0); err != nil || !result.Complete() {
				t.Fatalf("source deletion replay = %+v, %v", result, err)
			}
			if err := deletion.Capture(t.Context(), safety, "source", 0); err != nil {
				t.Fatal(err)
			}
			if _, err := l1.New(w.pool).Delete(t.Context(), w.issue); err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "source", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(t.Context(), w.pool, safety, "source", proof, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := safety.Snapshot(t.Context()); err != nil {
				t.Fatalf("completed deletion did not restore trust: %v", err)
			}
			if when == "before preparation" {
				before := activity.Total()
				a = prepare(1)
				if activity.Total() != before {
					t.Fatal("preparation queried Postgres for pre-deletion requests")
				}
				if status := w.calls.ReadProjectionStatus(); status.Entries != 0 || status.PreparedEntries != 0 {
					t.Fatalf("preparation retained pre-deletion requests: %+v", status)
				}
			}
			publish(a)
			safe := map[string]any{"text": "newly admitted safe query"}
			w.http(t, kyle, "resolve", safe)
			checkRetention := func() {
				t.Helper()
				status := w.calls.ReadProjectionStatus()
				if status.Entries != 1 || status.PreparedEntries != 0 {
					t.Fatalf("pre-deletion requests survived publication: %+v", status)
				}
				if status.Bytes > status.ByteLimit || status.Entries > status.EntryLimit {
					t.Fatalf("unbounded retention: %+v", status)
				}
			}
			checkRetention()
			for _, generation := range []uint64{2, 3} {
				a = prepare(generation)
				if status := w.calls.ReadProjectionStatus(); status.PreparedEntries != 1 {
					t.Fatalf("refresh retained pre-deletion requests: %+v", status)
				}
				publish(a)
				before := activity.Total()
				w.http(t, kyle, "resolve", safe)
				if activity.Total() != before {
					t.Fatal("published safe request was not warm")
				}
				checkRetention()
			}
			a = prepare(4)
			if status := w.calls.ReadProjectionStatus(); status.Entries != 1 || status.PreparedEntries != 1 {
				t.Fatalf("safe serving and prepared banks = %+v", status)
			}
			close(held.resume)
			select {
			case <-held.applied:
			case <-time.After(5 * time.Second):
				t.Fatal("delayed invalidation was not applied")
			}
			if status := w.calls.ReadProjectionStatus(); status.Entries != 1 || status.PreparedEntries != 1 {
				t.Fatalf("delayed invalidation changed safe banks: %+v", status)
			}
			publish(a)
			before := activity.Total()
			w.http(t, kyle, "resolve", safe)
			if activity.Total() != before {
				t.Fatal("delayed invalidation evicted a newly admitted safe request")
			}
			for _, request := range old {
				before := activity.Total()
				misses := w.calls.ReadProjectionStatus().Misses
				status, body := w.post(t, "/v1/"+request.name, kyle, string(mustJSON(t, request.args)))
				want := 200
				if request.name == "get_l1" {
					want = 404
				}
				if status != want {
					t.Fatalf("%s after deletion = %d %s", request.name, status, body)
				}
				if activity.Total() == before || w.calls.ReadProjectionStatus().Misses != misses+1 {
					t.Fatalf("%s reused a pre-deletion hot request", request.name)
				}
			}
		})
	}
}

func TestDeletionInvalidationRejectsInFlightReadPreparation(t *testing.T) {
	for _, operation := range []string{"resolve", "get_l1"} {
		t.Run(operation, func(t *testing.T) {
			w, _ := projectionWorld(t)
			value, _ := auditFixtures.Load(w.calls)
			fixture := value.(auditFixture)
			backend := fixture.backend
			held := &heldReadInvalidation{Backend: backend, entered: make(chan struct{}), resume: make(chan struct{}), applied: make(chan struct{}), prepared: make(chan struct{}), finish: make(chan struct{})}
			if err := w.calls.WithAuthorization(t.Context(), held); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() { stopped <- w.calls.RunReadProjections(ctx) }()
			t.Cleanup(func() {
				cancel()
				if err := <-stopped; err != nil {
					t.Error(err)
				}
			})
			select {
			case <-held.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("invalidation did not reach its notification wait")
			}
			args := map[string]any{"text": "private in-flight query"}
			if operation == "get_l1" {
				args = map[string]any{"id": w.issue}
			}
			w.http(t, kyle, operation, args)
			digest, err := fixture.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			stamp, err := safety.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			fence, err := backend.AcquireFence(t.Context(), "in-flight-redaction")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "in-flight-redaction", WindowID: "in-flight-redaction", Participant: "api-reads", Stage: control.Projection, Generation: 1, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			held.preparing.Store(true)
			if _, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, 0, fence, a); err != nil {
				t.Fatal(err)
			}
			select {
			case <-held.prepared:
			case <-time.After(5 * time.Second):
				t.Fatal("preparation did not reach its final revision check")
			}
			deleting := make(chan error, 1)
			go func() {
				_, err := safety.Begin(ctx, "erase-during-preparation", "scope", authorization.Deletion)
				deleting <- err
			}()
			t.Cleanup(func() {
				cancel()
				<-deleting
			})
			wait, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			if next, err := safety.Wait(wait, stamp); err != nil || next.RedactionEpoch <= stamp.RedactionEpoch {
				t.Fatalf("deletion admission = %+v, %v", next, err)
			}
			close(held.resume)
			select {
			case <-held.applied:
			case <-time.After(5 * time.Second):
				t.Fatal("invalidation did not overtake preparation")
			}
			if status := w.calls.ReadProjectionStatus(); status.Entries != 0 || status.PreparedEntries != 0 {
				t.Fatalf("invalidation retained old requests: %+v", status)
			}
			close(held.finish)
			completion, err := control.Wait[control.Completion](wait, backend, control.Completions, a.ID, 0)
			if err != nil || completion.Value.Complete {
				t.Fatalf("invalidated preparation completed: %+v, %v", completion, err)
			}
			if status := w.calls.ReadProjectionStatus(); status.Entries != 0 || status.PreparedEntries != 0 {
				t.Fatalf("in-flight preparation restored old requests: %+v", status)
			}
		})
	}
}

// TestWindowCompletesWhileAnObligationIsPending prepares nothing reusable under a
// fence that only a later window can retire, so that window can begin.
func TestWindowCompletesWhileAnObligationIsPending(t *testing.T) {
	w, activity := projectionWorld(t)
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- w.calls.RunReadProjections(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	args := map[string]any{"text": "hot query"}
	w.http(t, kyle, "resolve", args)
	digest, err := fixture.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	safety := authorization.Authority{Backend: fixture.backend, Digest: digest}
	arrival, err := safety.Begin(t.Context(), "arrival", w.src, authorization.Ingestion)
	if err != nil {
		t.Fatal(err)
	}
	fence, err := fixture.backend.AcquireFence(t.Context(), "pending-obligation")
	if err != nil {
		t.Fatal(err)
	}
	var published uint64
	complete := func(generation uint64) control.Completion {
		t.Helper()
		id := fmt.Sprintf("pending-%d", generation)
		a := control.Assignment{ID: id, WindowID: id, Participant: "api-reads", Stage: control.Projection, Generation: generation, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
		prior, err := control.Read[control.Assignment](t.Context(), fixture.backend, control.Assignments, a.Participant)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := control.Put(t.Context(), fixture.backend, control.Assignments, a.Participant, prior.Version, fence, a); err != nil {
			t.Fatal(err)
		}
		wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		completion, err := control.Wait[control.Completion](wait, fixture.backend, control.Completions, id, 0)
		if err != nil || !completion.Value.Complete {
			t.Fatalf("preparation = %+v, %v", completion, err)
		}
		pub := control.PublishGeneration{WindowID: id, Generation: generation, Fence: fence, CompletedAt: time.Now().UTC()}
		if published, err = control.Put(t.Context(), fixture.backend, control.Generations, control.Current, published, fence, pub); err != nil {
			t.Fatal(err)
		}
		return completion.Value
	}
	if done := complete(1); done.Code != "withheld" {
		t.Fatalf("preparation under a pending obligation = %+v", done)
	}
	if status := w.calls.ReadProjectionStatus(); status.PreparedEntries != 0 {
		t.Fatalf("preparation under a pending obligation retained results: %+v", status)
	}
	if code, body := w.post(t, "/v1/resolve", kyle, string(mustJSON(t, args))); code != 503 {
		t.Fatalf("read under a pending obligation = %d %s", code, body)
	}
	if err := safety.Complete(t.Context(), arrival, []inbox.Change{{Namespace: "verified", Key: arrival.ID, Data: []byte("done")}}); err != nil {
		t.Fatal(err)
	}
	before := activity.Total()
	w.http(t, kyle, "resolve", args)
	if activity.Total() == before {
		t.Fatal("the withheld generation served a result it did not prepare")
	}
	if done := complete(2); done.Code != "" {
		t.Fatalf("preparation after the obligation = %+v", done)
	}
	before = activity.Total()
	w.http(t, kyle, "resolve", args)
	if activity.Total() != before {
		t.Fatal("the prepared request was not warm")
	}
}
