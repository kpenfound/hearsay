package window_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/window"
)

func TestWindowRestartPreservesStageAndScheduledRecovery(t *testing.T) {
	for _, stage := range []control.Stage{control.Ingest, control.Sources, control.Assert, control.Projection} {
		t.Run(string(stage), func(t *testing.T) {
			options := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test",
				MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			open := func() *inbox.Store {
				t.Helper()
				store, err := inbox.Open(t.Context(), options)
				if err != nil {
					t.Fatal(err)
				}
				return store
			}
			store := open()
			defer func() { _ = store.Close() }()
			first, err := store.Append(t.Context(), inbox.AppendRequest{Kind: "audit", Owner: "owner", Identity: "captured", Payload: []byte("audit")})
			if err != nil {
				t.Fatal(err)
			}
			var recovering atomic.Bool
			var distills atomic.Int32
			handle := func(_ context.Context, a control.Assignment) (control.StageResult, error) {
				if a.Stage == control.Distill {
					distills.Add(1)
				}
				return control.StageResult{Complete: a.Stage != stage || recovering.Load(), Code: "deferred"}, nil
			}
			startWorkers := func(backend inbox.Backend) func() {
				t.Helper()
				stopPeers := peers(t, backend, handle)
				stopIngest := launch(t, func(ctx context.Context) error {
					return control.RunParticipant(ctx, backend, "ingress", []control.Stage{control.Ingest}, handle)
				})
				if err := control.Register(t.Context(), backend, control.Participant{Name: "source", Stage: control.Sources}); err != nil {
					t.Fatal(err)
				}
				stopSources := launch(t, func(ctx context.Context) error {
					return control.RunParticipant(ctx, backend, "source", []control.Stage{control.Sources}, handle)
				})
				if err := control.Register(t.Context(), backend, control.Participant{Name: "read", Stage: control.Projection}); err != nil {
					t.Fatal(err)
				}
				stopProjection := launch(t, func(ctx context.Context) error { return control.RunProjection(ctx, backend, "read", handle) })
				return func() { stopProjection(); stopSources(); stopIngest(); stopPeers() }
			}
			stopWorkers := startWorkers(store)
			c := newClock()
			stopCoordinator := launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
			c.set(schedule(t, c))
			blocked := waitProgress(t, store, func(p window.Progress) bool { return p.State == "blocked" })
			if blocked.Window.Stage != stage || blocked.Window.Cutoff != first.Sequence {
				t.Fatalf("blocked = %+v", blocked)
			}
			stopCoordinator()
			stopWorkers()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = open()
			later, err := store.Append(t.Context(), inbox.AppendRequest{Kind: "audit", Owner: "owner", Identity: "later", Payload: []byte("later")})
			if err != nil {
				t.Fatal(err)
			}
			recovering.Store(true)
			stopWorkers = startWorkers(store)
			defer stopWorkers()
			stopCoordinator = launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
			c.set(blocked.RetryAt)
			finished := waitProgress(t, store, func(p window.Progress) bool { return p.State == "complete" })
			if finished.Window.ID != blocked.Window.ID || finished.Window.Cutoff != first.Sequence ||
				finished.Window.Fence <= blocked.Window.Fence || distills.Load() != 1 {
				t.Fatalf("restart = %+v; distills=%d", finished, distills.Load())
			}
			pending, err := store.LookupReceipt(t.Context(), "owner", later.ID)
			if err != nil || pending.Outcome.Status != inbox.Pending {
				t.Fatalf("later receipt = %+v, %v", pending, err)
			}
			stopCoordinator()
		})
	}
}

func TestWindowRestartFencesInterruptedExecutionBeforeRecovery(t *testing.T) {
	for _, stage := range []control.Stage{control.Sources, control.Distill} {
		t.Run(string(stage), func(t *testing.T) {
			store := controltest.Open(t)
			backend := remote(t, store)
			if err := control.Register(t.Context(), backend, control.Participant{Name: "source", Stage: control.Sources}); err != nil {
				t.Fatal(err)
			}
			c := newClock()
			boundary := time.Now().UTC().Truncate(window.Cadence)
			c.set(boundary.Add(-window.Cadence))
			stageTimeout := time.Now().Add(5 * time.Second).Sub(boundary)
			entered := make(chan control.Assignment, 1)
			canceled := make(chan struct{})
			joined := make(chan struct{})
			release := make(chan struct{})
			releaseWork := sync.OnceFunc(func() { close(release) })
			defer releaseWork()
			var calls atomic.Int32
			handle := func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
				if a.Stage == stage && calls.Add(1) == 1 {
					entered <- a
					<-ctx.Done()
					close(canceled)
					<-release
					close(joined)
					return control.StageResult{}, ctx.Err()
				}
				return control.StageResult{Complete: true}, nil
			}
			stopPeers := peers(t, backend, handle)
			defer stopPeers()
			for _, participant := range []struct {
				name  string
				stage control.Stage
			}{{"ingress", control.Ingest}, {"source", control.Sources}} {
				stop := launch(t, func(ctx context.Context) error {
					return control.RunParticipant(ctx, backend, participant.name, []control.Stage{participant.stage}, handle)
				})
				defer stop()
			}
			stopCoordinator := launch(t, (window.Coordinator{Backend: store, Clock: c, StageTimeout: stageTimeout}).Run)
			c.set(schedule(t, c))
			var interrupted control.Assignment
			select {
			case interrupted = <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("worker did not start admitted execution")
			}
			stopCoordinator()
			later, err := store.Append(t.Context(), inbox.AppendRequest{Kind: "audit", Owner: "owner", Identity: "later", Payload: []byte("audit")})
			if err != nil {
				t.Fatal(err)
			}
			stopCoordinator = launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
			blocked := waitProgress(t, store, func(p window.Progress) bool { return p.State == "blocked" })
			if blocked.Failure != "recovering_execution" || blocked.Window.Stage != stage ||
				blocked.Window.Cutoff != interrupted.Cutoff || blocked.RetryAt.Before(interrupted.ExpiresAt) || calls.Load() != 1 {
				t.Fatalf("interrupted execution was replaced before its lease boundary: %+v; calls=%d", blocked, calls.Load())
			}
			select {
			case <-canceled:
			case <-time.After(5 * time.Second):
				t.Fatal("replacement fence did not cancel the old worker")
			}
			releaseWork()
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Fatal("canceled worker did not join")
			}
			completion, err := control.Read[control.Completion](t.Context(), backend, control.Completions, interrupted.ID)
			if err != nil || completion.Version != 0 {
				t.Fatalf("fenced worker committed completion: %+v, %v", completion, err)
			}
			c.set(blocked.RetryAt)
			finished := waitProgress(t, store, func(p window.Progress) bool { return p.State == "complete" })
			if finished.Window.ID != interrupted.WindowID || finished.Window.Cutoff != interrupted.Cutoff ||
				finished.Window.Fence <= interrupted.Fence || calls.Load() != 2 {
				t.Fatalf("recovery changed the batch or repeated completed work: %+v; calls=%d", finished, calls.Load())
			}
			pending, err := store.LookupReceipt(t.Context(), "owner", later.ID)
			if err != nil || pending.Outcome.Status != inbox.Pending {
				t.Fatalf("later arrival was processed during recovery: %+v, %v", pending, err)
			}
			stopCoordinator()
		})
	}
}
