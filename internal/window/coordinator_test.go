package window_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/window"
)

type clock struct {
	mu      sync.Mutex
	now     time.Time
	changed chan struct{}
	waits   chan time.Time
}

func newClock() *clock {
	return &clock{now: time.Now(), changed: make(chan struct{}), waits: make(chan time.Time, 20)}
}
func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clock) set(now time.Time) {
	c.mu.Lock()
	c.now = now
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
}
func (c *clock) Wait(ctx context.Context, until time.Time) error {
	select {
	case c.waits <- until:
	default:
	}
	for {
		c.mu.Lock()
		now, changed := c.now, c.changed
		c.mu.Unlock()
		if !now.Before(until) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func launch(t *testing.T, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-stopped:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(5 * time.Second):
				t.Error("service did not join on cancellation")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitProgress(t *testing.T, backend inbox.Backend, match func(window.Progress) bool) window.Progress {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var after uint64
	var last window.Progress
	for {
		current, err := control.Wait[window.Progress](ctx, backend, window.StateNamespace, control.Current, after)
		if err != nil {
			t.Fatalf("waiting for processing progress: %v; last progress=%+v", err, last)
		}
		last = current.Value
		if match(current.Value) {
			return current.Value
		}
		after = current.Version
	}
}

func schedule(t *testing.T, c *clock) time.Time {
	t.Helper()
	select {
	case until := <-c.waits:
		return until
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator did not schedule a boundary")
		return time.Time{}
	}
}

func peers(t *testing.T, backend inbox.Backend, handle control.StageHandler) func() {
	t.Helper()
	stops := []func(){}
	for _, name := range []string{"distiller", "assert-worker"} {
		name := name
		stops = append(stops, launch(t, func(ctx context.Context) error {
			return control.RunParticipant(ctx, backend, name, []control.Stage{control.Distill, control.Assert, control.Housekeeping}, handle)
		}))
	}
	return func() {
		for _, stop := range stops {
			stop()
		}
	}
}

func remote(t *testing.T, backend inbox.Backend) inbox.Backend {
	t.Helper()
	token := "01234567890123456789012345678901"
	identity := control.Identity{Deployment: "test", ConfigDigest: "test"}
	handler, err := control.NewHandler(control.ServerOptions{MaxRequestBytes: 16 << 20, Backend: backend, Identity: identity, Credentials: map[string]control.Access{token: {Service: true}}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := control.NewClient(server.URL, token, identity)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type replayWriter func(context.Context, inbox.Record) (inbox.Outcome, error)

func (f replayWriter) Commit(ctx context.Context, record inbox.Record) (inbox.Outcome, error) {
	return f(ctx, record)
}

func TestWindowRetainsIngestionBarrierAndCutoff(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		name := "committed"
		if terminal {
			name = "valid terminal"
		}
		t.Run(name, func(t *testing.T) {
			store := controltest.Open(t)
			backend := remote(t, store)
			first, err := backend.Append(t.Context(), inbox.AppendRequest{Owner: "source", Kind: "ingest.event", Identity: "first", Payload: []byte("first")})
			if err != nil {
				t.Fatal(err)
			}
			c := newClock()
			var retry atomic.Bool
			retry.Store(true)
			d := ingress.Drainer{Backend: backend, Writer: replayWriter(func(_ context.Context, record inbox.Record) (inbox.Outcome, error) {
				if record.Receipt.ID != first.ID {
					t.Error("replayed a later arrival")
				}
				if retry.Load() {
					return inbox.Outcome{}, errors.New("retryable write")
				}
				status := inbox.Committed
				if terminal {
					status = inbox.Terminal
				}
				return inbox.Outcome{Status: status, Code: "confirmed"}, nil
			})}
			stopIngest := launch(t, func(ctx context.Context) error {
				return control.RunParticipant(ctx, backend, "ingress", []control.Stage{control.Ingest},
					func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
						result, err := d.DrainThrough(ctx, a.Cutoff, a.Fence)
						return control.StageResult{Complete: err == nil && result.Complete()}, err
					})
			})
			defer stopIngest()
			var distills atomic.Int32
			stopPeers := peers(t, backend, func(_ context.Context, a control.Assignment) (control.StageResult, error) {
				if a.Cutoff != first.Sequence {
					t.Errorf("stage cutoff = %d, want %d", a.Cutoff, first.Sequence)
				}
				if a.Stage == control.Distill {
					distills.Add(1)
				}
				return control.StageResult{Complete: true}, nil
			})
			defer stopPeers()
			stop := launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
			boundary := schedule(t, c)
			if boundary.Minute()%15 != 0 || boundary.Second() != 0 {
				t.Fatalf("unaligned boundary: %s", boundary)
			}
			c.set(boundary)
			blocked := waitProgress(t, store, func(p window.Progress) bool { return p.State == "blocked" })
			if blocked.Window.Stage != control.Ingest || blocked.Window.Cutoff != first.Sequence || distills.Load() != 0 {
				t.Fatalf("ingestion barrier = %+v, distills=%d", blocked, distills.Load())
			}
			later, err := backend.Append(t.Context(), inbox.AppendRequest{Owner: "source", Kind: "ingest.event", Identity: "later", Payload: []byte("later")})
			if err != nil {
				t.Fatal(err)
			}
			status, err := window.ReadStatus(t.Context(), backend, boundary.Add(20*time.Minute))
			if err != nil || status.Backlog.Pending != 2 || status.Failure == "" || status.Overrun != 5*time.Minute {
				t.Fatalf("blocked status = %+v, %v", status, err)
			}
			retry.Store(false)
			c.set(blocked.RetryAt)
			finished := waitProgress(t, store, func(p window.Progress) bool { return p.State == "complete" })
			if finished.Window.ID != blocked.Window.ID || finished.Window.Cutoff != first.Sequence || finished.LastSuccessful.Generation != 1 || distills.Load() != 1 {
				t.Fatalf("recovered window = %+v, distills=%d", finished, distills.Load())
			}
			pending, err := backend.LookupReceipt(t.Context(), "source", later.ID)
			if err != nil || pending.Outcome.Status != inbox.Pending {
				t.Fatalf("later arrival = %+v, %v", pending, err)
			}
			stop()
		})
	}
}

func TestWindowRequiresConfirmedIngestionDespiteParticipantSuccess(t *testing.T) {
	store := controltest.Open(t)
	_, err := store.Append(t.Context(), inbox.AppendRequest{Owner: "source", Kind: "ingest.event", Identity: "pending", Payload: []byte("pending")})
	if err != nil {
		t.Fatal(err)
	}
	c := newClock()
	stopIngest := launch(t, func(ctx context.Context) error {
		return control.RunParticipant(ctx, store, "ingress", []control.Stage{control.Ingest},
			func(context.Context, control.Assignment) (control.StageResult, error) {
				return control.StageResult{Complete: true}, nil
			})
	})
	defer stopIngest()
	stop := launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
	c.set(schedule(t, c))
	blocked := waitProgress(t, store, func(p window.Progress) bool { return p.State == "blocked" })
	if blocked.Failure != "ingestion_unresolved" || blocked.Window.Stage != control.Ingest {
		t.Fatalf("unverified barrier = %+v", blocked)
	}
	stop()
}

func TestWindowPublishesOnlyAllPreparedGenerations(t *testing.T) {
	store := controltest.Open(t)
	backend := remote(t, store)
	c := newClock()
	stopIngest := launch(t, func(ctx context.Context) error {
		return control.RunParticipant(ctx, backend, "ingress", []control.Stage{control.Ingest},
			func(context.Context, control.Assignment) (control.StageResult, error) {
				return control.StageResult{Complete: true}, nil
			})
	})
	defer stopIngest()
	distilling := make(chan control.Assignment, 1)
	release := make(chan struct{})
	var distills atomic.Int32
	stopPeers := peers(t, backend, func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
		if a.Stage == control.Distill {
			distills.Add(1)
			if a.Generation == 2 {
				distilling <- a
				select {
				case <-release:
				case <-ctx.Done():
					return control.StageResult{}, ctx.Err()
				}
			}
		}
		return control.StageResult{Complete: true}, nil
	})
	defer stopPeers()
	for _, name := range []string{"reads", "watches"} {
		if err := control.Register(t.Context(), backend, control.Participant{Name: name, Stage: control.Projection}); err != nil {
			t.Fatal(err)
		}
	}
	var failed atomic.Bool
	var prepared atomic.Int32
	for _, name := range []string{"reads", "watches"} {
		name := name
		stop := launch(t, func(ctx context.Context) error {
			return control.RunProjection(ctx, backend, name, func(_ context.Context, a control.Assignment) (control.StageResult, error) {
				if a.Generation == 2 && name == "watches" && !failed.Swap(true) {
					return control.StageResult{Code: "refresh_failed"}, nil
				}
				prepared.Add(1)
				return control.StageResult{Complete: true}, nil
			})
		})
		defer stop()
	}
	stop := launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
	c.set(schedule(t, c))
	first := waitProgress(t, store, func(p window.Progress) bool { return p.State == "complete" })
	if prepared.Load() != 2 {
		t.Fatalf("published before preparations: %d", prepared.Load())
	}
	c.set(first.NextAt)
	var a control.Assignment
	select {
	case a = <-distilling:
	case <-time.After(5 * time.Second):
		t.Fatal("second window did not distill")
	}
	c.set(first.NextAt.Add(31 * time.Minute))
	status, err := window.ReadStatus(t.Context(), backend, c.Now())
	if err != nil || status.Window.ID != a.WindowID || status.Window.Stage != control.Distill || status.Overrun != 16*time.Minute ||
		status.LastSuccessful.Generation != 1 || distills.Load() != 2 {
		t.Fatalf("overlong status = %+v, %v", status, err)
	}
	close(release)
	blocked := waitProgress(t, store, func(p window.Progress) bool { return p.State == "blocked" })
	current, err := control.Read[control.PublishGeneration](t.Context(), backend, control.Generations, control.Current)
	if err != nil || current.Value.Generation != 1 || blocked.Window.Stage != control.Projection {
		t.Fatalf("partial publication = %+v, %v; progress=%+v", current, err, blocked)
	}
	if err := control.Register(t.Context(), backend, control.Participant{Name: "late-reader", Stage: control.Projection}); err != nil {
		t.Fatal(err)
	}
	latePrepared := make(chan struct{}, 1)
	stopLate := launch(t, func(ctx context.Context) error {
		return control.RunProjection(ctx, backend, "late-reader", func(context.Context, control.Assignment) (control.StageResult, error) {
			latePrepared <- struct{}{}
			return control.StageResult{Complete: true}, nil
		})
	})
	defer stopLate()
	c.set(blocked.RetryAt)
	second := waitProgress(t, store, func(p window.Progress) bool { return p.State == "complete" && p.Generation == 2 })
	select {
	case <-latePrepared:
	default:
		t.Fatal("publication omitted a registered preparation")
	}
	if second.Window.ID != a.WindowID || second.LastSuccessful.Generation != 2 || !second.NextAt.After(c.Now()) || distills.Load() != 2 {
		t.Fatalf("recovered publication = %+v, distills=%d", second, distills.Load())
	}
	stop()
}
