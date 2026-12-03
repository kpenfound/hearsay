//go:build integration

package api_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

type heldWatchGeneration struct {
	inbox.Backend
	hold     atomic.Bool
	read     chan struct{}
	resume   chan struct{}
	observed chan struct{}
	once     sync.Once
}

func (b *heldWatchGeneration) LoadState(ctx context.Context, namespace, key string) (inbox.State, error) {
	state, err := b.Backend.LoadState(ctx, namespace, key)
	if err == nil && namespace == control.Generations && b.hold.CompareAndSwap(true, false) {
		close(b.read)
		select {
		case <-b.resume:
		case <-ctx.Done():
			return inbox.State{}, ctx.Err()
		}
	}
	return state, err
}

func (b *heldWatchGeneration) WaitState(ctx context.Context, namespace, key string, after uint64) (inbox.State, error) {
	if namespace == control.Generations && after != 0 {
		b.once.Do(func() { close(b.observed) })
	}
	return b.Backend.WaitState(ctx, namespace, key, after)
}

func TestWatchPublicationCannotLoseWakeDuringAdmission(t *testing.T) {
	var held *heldWatchGeneration
	w := newWatchWorldWith(t, func(w *watchWorld) {
		value, _ := auditFixtures.Load(w.calls)
		fixture := value.(auditFixture)
		held = &heldWatchGeneration{Backend: fixture.backend, read: make(chan struct{}), resume: make(chan struct{}), observed: make(chan struct{})}
		if err := w.calls.WithAuthorization(t.Context(), held); err != nil {
			t.Fatal(err)
		}
		fixture.backend = held
		auditFixtures.Store(w.calls, fixture)
	})
	start := watchCall(t, w.calls, kyle, w.repo, "")
	event := w.emit(t, w.src, "acme/w#1", connector.KindIssue, openACL)
	w.distil(t, w.src, "acme/w#1", []string{w.repo}, openACL, event)
	w.pumped(t)
	a, complete := w.prepare(t)
	if !complete {
		t.Fatal("watch generation did not prepare")
	}
	w.calls.WithWatch(5*time.Second, 0)
	held.hold.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{}, 1)
	var body []byte
	var watchErr error
	go func() {
		body, watchErr = w.calls.Call(ctx, kyle, "watch", mustJSON(t, map[string]string{"scope": w.repo, "after": start.Cursor}))
		done <- struct{}{}
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-held.read:
	case <-time.After(time.Second):
		t.Fatal("watch did not reach its generation observation")
	}
	before := w.activity.Total()
	w.completeGeneration(t, a)
	select {
	case <-held.observed:
	case <-time.After(time.Second):
		t.Fatal("private publication subscription did not apply its local wake")
	}
	close(held.resume)
	select {
	case <-done:
		done <- struct{}{}
		if watchErr != nil {
			t.Fatal(watchErr)
		}
		got := decodeWatched(t, body)
		if len(got.Notifications) != 1 || got.Notifications[0].Event != event || got.Freshness.Generation != a.Generation || got.Freshness.CompletedAt.IsZero() {
			t.Fatalf("publication wake = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("publication was lost between generation observation and local wait")
	}
	if w.activity.Total() != before {
		t.Fatal("publication race fell through to Postgres")
	}
}
