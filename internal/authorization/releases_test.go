package authorization_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/poll"
)

type severedBackend struct {
	inbox.Backend
	severed, answerLost atomic.Bool
}

var errSevered = errors.New("owner unreachable")

func (b *severedBackend) LoadState(ctx context.Context, namespace, key string) (inbox.State, error) {
	if b.severed.Load() {
		return inbox.State{}, errSevered
	}
	return b.Backend.LoadState(ctx, namespace, key)
}

func (b *severedBackend) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	if b.severed.Load() {
		return inbox.BatchResult{}, errSevered
	}
	result, err := b.Backend.Accept(ctx, batch)
	if b.answerLost.CompareAndSwap(true, false) {
		return inbox.BatchResult{}, errSevered
	}
	return result, err
}

func TestClientReportsCompletionAfterOwnerOutage(t *testing.T) {
	for _, name := range []string{"release refused", "reservation answer lost"} {
		t.Run(name, func(t *testing.T) {
			store, owner := open(t)
			_, reader := private(t, store)
			severed := &severedBackend{Backend: reader.Backend}
			reader.Backend, reader.Releases = severed, authorization.NewReleases()
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan struct{})
			go func() { defer close(stopped); reader.Releases.Run(ctx, reader) }()
			t.Cleanup(func() { cancel(); <-stopped })
			stamp, err := reader.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if name == "reservation answer lost" {
				severed.answerLost.Store(true)
				if _, err := reader.Publish(t.Context(), stamp); !errors.Is(err, errSevered) {
					t.Fatalf("reservation = %v", err)
				}
			} else {
				permit, err := reader.Publish(t.Context(), stamp)
				if err != nil {
					t.Fatal(err)
				}
				severed.severed.Store(true)
				if err := permit.Release(t.Context()); !errors.Is(err, errSevered) {
					t.Fatalf("release = %v", err)
				}
				if _, err := owner.VerificationGuard(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("unreported completion retired its reservation: %v", err)
				}
				severed.severed.Store(false)
			}
			poll.Within(t, "owed completion reported", 5*time.Second, func() bool {
				_, err := owner.VerificationGuard(t.Context())
				return err == nil
			})
		})
	}
}
