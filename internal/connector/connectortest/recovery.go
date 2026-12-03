package connectortest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/poll"
)

type interruptedBackend struct {
	inbox.Backend
	mode   string
	hit    chan struct{}
	failed atomic.Bool
}

func (b *interruptedBackend) Append(ctx context.Context, req inbox.AppendRequest) (inbox.Receipt, error) {
	if b.mode == "lost acceptance response" && b.failed.CompareAndSwap(false, true) {
		_, err := b.Backend.Append(ctx, req)
		close(b.hit)
		if err != nil {
			return inbox.Receipt{}, err
		}
		return inbox.Receipt{}, errors.New("acceptance response lost")
	}
	return b.Backend.Append(ctx, req)
}

func (b *interruptedBackend) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	for _, change := range batch.Changes {
		if change.Namespace == "connector.cursor" && b.mode == "checkpoint refusal" && b.failed.CompareAndSwap(false, true) {
			close(b.hit)
			return inbox.BatchResult{}, errors.New("checkpoint write refused")
		}
	}
	return b.Backend.Accept(ctx, batch)
}

type backfillOnly struct {
	connector.Connector
	backfill connector.Backfiller
}

func (c *backfillOnly) Poll(context.Context, connector.Sink) error { return nil }
func (c *backfillOnly) Backfill(ctx context.Context, sink connector.Sink, from connector.Cursor) (connector.BackfillResult, error) {
	return c.backfill.Backfill(ctx, sink, from)
}

// BackfillRecovery exercises a shipped history walker with runtime-owned local checkpoints.
// It interrupts durable acceptance or checkpoint advancement, reopens retained storage,
// and checks that the resumed walk accepts each logical event once.
func BackfillRecovery(t *testing.T, src connector.SourceConfig, factory connector.Factory, want int) {
	t.Helper()
	recoverRuntime(t, src, factory, want, false)
}

// StreamRecovery exercises source redelivery after a lost durable acceptance response and restart.
func StreamRecovery(t *testing.T, src connector.SourceConfig, factory connector.Factory, want int) {
	t.Helper()
	recoverRuntime(t, src, factory, want, true)
}

func recoverRuntime(t *testing.T, src connector.SourceConfig, factory connector.Factory, want int, stream bool) {
	t.Helper()
	modes := []string{"lost acceptance response"}
	if !stream {
		modes = append(modes, "checkpoint refusal")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 16 << 20, MaxPending: 1000, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			open := func() *inbox.Store {
				t.Helper()
				store, err := inbox.Open(t.Context(), opts)
				if err != nil {
					t.Fatal(err)
				}
				return store
			}
			store := open()
			defer func() { _ = store.Close() }()
			backend := &interruptedBackend{Backend: store, mode: mode, hit: make(chan struct{})}
			run := func(backend inbox.Backend) (*connector.Runtime, func()) {
				t.Helper()
				reg := connector.NewRegistry()
				if err := reg.Register(src.Type, func(ctx context.Context, src connector.SourceConfig) (connector.Connector, error) {
					c, err := factory(ctx, src)
					if err != nil {
						return nil, err
					}
					if stream {
						return c, nil
					}
					b, ok := c.(connector.Backfiller)
					if !ok {
						return nil, fmt.Errorf("source has no backfill")
					}
					return &backfillOnly{Connector: c, backfill: b}, nil
				}); err != nil {
					t.Fatal(err)
				}
				options := connector.RuntimeOptions{Sources: []connector.SourceConfig{src}, Registry: reg,
					Sink: &connector.Recorder{}, Windowed: true, Resyncs: connector.LocalResyncs{Backend: backend}, Acceptance: ingress.Factory(backend, nil), Cursors: connector.LocalCursors{Backend: backend},
					Lookup:  func(value string) (string, bool) { return value, true },
					Cadence: connector.Cadence{MinRefresh: time.Hour, Refresh: time.Hour, Shutdown: time.Second}}
				if stream {
					options.Cursors = nil
				}
				rt, err := connector.NewRuntime(t.Context(), options)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() { done <- rt.Run(ctx) }()
				return rt, func() {
					cancel()
					select {
					case err := <-done:
						if err != nil {
							t.Error(err)
						}
					case <-time.After(10 * time.Second):
						t.Fatal("runtime did not stop")
					}
				}
			}
			_, stop := run(backend)
			select {
			case <-backend.hit:
			case <-time.After(10 * time.Second):
				stop()
				t.Fatal("source never reached injected interruption")
			}
			stop()
			state, err := (connector.LocalCursors{Backend: store}).Load(t.Context(), src.ID)
			if err != nil || state.Done || state.Events != 0 {
				t.Fatalf("interrupted checkpoint = %+v, %v", state, err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = open()
			rt, stop := run(store)
			defer stop()
			poll.Until(t, "resumed history to finish", func() bool {
				if stream {
					return !rt.Health(t.Context()).Sources[0].LastEventAt.IsZero()
				}
				return rt.Health(t.Context()).Sources[0].BackfillDone
			})
			stats, err := store.Stats(t.Context())
			if err != nil || stats.Pending != want {
				t.Fatalf("durably accepted logical events = %d, %v; want %d", stats.Pending, err, want)
			}
			cutoff, err := store.CaptureCutoff(t.Context(), "window")
			if err != nil {
				t.Fatal(err)
			}
			records, err := store.PendingThrough(t.Context(), cutoff, 0, 128)
			if err != nil {
				t.Fatal(err)
			}
			for _, record := range records {
				env, err := ingress.Decode(record)
				if err != nil {
					t.Fatal(err)
				}
				var ev connector.Event
				if err := json.Unmarshal(env.Payload, &ev); err != nil || ev.Source != src.ID {
					t.Fatalf("accepted source event = %+v, %v", ev, err)
				}
			}
		})
	}
}
