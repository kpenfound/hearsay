//go:build integration

package api_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func sameWatchAnswer(t *testing.T, a, b answer) bool {
	t.Helper()
	return a.status == b.status && a.isError == b.isError && bytes.Equal(readWithoutCompletionAge(t, []byte(a.body)), readWithoutCompletionAge(t, []byte(b.body)))
}

func (w *watchWorld) runProjections(t *testing.T) {
	t.Helper()
	if err := w.calls.EnableWatchProjections(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- w.calls.RunWatchProjections(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("watch projections did not join")
		}
	})
}

func (w *watchWorld) prepare(t *testing.T) (control.Assignment, bool) {
	t.Helper()
	value, _ := auditFixtures.Load(w.calls)
	backend := value.(auditFixture).backend
	if w.watchFence == 0 {
		var err error
		w.watchFence, err = backend.AcquireFence(t.Context(), "watch-projection")
		if err != nil {
			t.Fatal(err)
		}
	}
	w.watchAssignment++
	a := control.Assignment{ID: fmt.Sprintf("watch-%d", w.watchAssignment), Participant: "api-watches", WindowID: fmt.Sprintf("window-%d", w.watchGeneration+1), Generation: w.watchGeneration + 1, Stage: control.Projection, Fence: w.watchFence, ExpiresAt: time.Now().Add(time.Minute)}
	prior, err := control.Read[control.Assignment](t.Context(), backend, control.Assignments, a.Participant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, prior.Version, a.Fence, a); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done, err := control.Wait[control.Completion](ctx, backend, control.Completions, a.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	return a, done.Value.Complete
}

func (w *watchWorld) publish(t *testing.T) bool {
	t.Helper()
	a, complete := w.prepare(t)
	if !complete {
		return false
	}
	w.completeGeneration(t, a)
	return true
}

func (w *watchWorld) completeGeneration(t *testing.T, a control.Assignment) {
	t.Helper()
	value, _ := auditFixtures.Load(w.calls)
	backend := value.(auditFixture).backend
	prior, err := control.Read[control.PublishGeneration](t.Context(), backend, control.Generations, control.Current)
	if err != nil {
		t.Fatal(err)
	}
	pub := control.PublishGeneration{WindowID: a.WindowID, Generation: a.Generation, Fence: a.Fence, CompletedAt: time.Now().UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, prior.Version, a.Fence, pub); err != nil {
		t.Fatal(err)
	}
	w.watchGeneration = a.Generation
}

func watchCall(t *testing.T, calls *api.Calls, caller api.Caller, scope, after string) api.Watched {
	t.Helper()
	body, err := calls.Call(t.Context(), caller, "watch", mustJSON(t, map[string]string{"scope": scope, "after": after}))
	if err != nil {
		t.Fatal(err)
	}
	return decodeWatched(t, body)
}
