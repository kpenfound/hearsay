// Package controltest admits processing stages for domain integration fixtures.
package controltest

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// Participant is a service and the stage its fixture needs.
type Participant struct {
	Name  string
	Stage control.Stage
}

// Open creates an isolated durable boundary owned by the test.
func Open(t testing.TB) *inbox.Store {
	t.Helper()
	store, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test",
		MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	return store
}

// Start admits successive bounded stages for fixtures that mutate Postgres
// directly. It exercises participant transport and execution, not the production
// coordinator's ingestion barrier or cadence. The returned stop function and
// test cleanup both cancel and join it.
func Start(t testing.TB, backend inbox.Backend, participants ...Participant) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, backend, participants) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-stopped:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(10 * time.Second):
				t.Error("fixture admissions did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func run(ctx context.Context, backend inbox.Backend, participants []Participant) error {
	fence, err := backend.AcquireFence(ctx, rand.Text())
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		for _, p := range participants {
			current, err := control.Read[control.Assignment](ctx, backend, control.Assignments, p.Name)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			id := rand.Text()
			a := control.Assignment{ID: id, WindowID: id, Participant: p.Name, Stage: p.Stage,
				Fence: fence, ExpiresAt: time.Now().Add(2 * time.Minute)}
			if _, err := control.Put(ctx, backend, control.Assignments, p.Name, current.Version, fence, a); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			_, err = control.Wait[control.Completion](ctx, backend, control.Completions, a.ID, 0)
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return fmt.Errorf("waiting for fixture %s: %w", p.Name, err)
			}
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
