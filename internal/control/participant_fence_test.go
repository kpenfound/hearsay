package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestParticipantWaitsForRecoveryAfterFenceChange(t *testing.T) {
	for _, reason := range []string{"fence", "revocation"} {
		t.Run(reason, func(t *testing.T) {
			store, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			fence, err := store.AcquireFence(t.Context(), "first")
			if err != nil {
				t.Fatal(err)
			}
			first := control.Assignment{ID: "first", WindowID: "window", Participant: "worker",
				Stage: control.Distill, Fence: fence, ExpiresAt: time.Now().Add(time.Second)}
			version, err := control.Put(t.Context(), store, control.Assignments, "worker", 0, fence, first)
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			joined := make(chan struct{})
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() {
				stopped <- control.RunParticipant(ctx, store, "worker", []control.Stage{control.Distill},
					func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
						if a.ID == first.ID {
							close(started)
							<-ctx.Done()
							close(joined)
							return control.StageResult{}, ctx.Err()
						}
						return control.StageResult{Complete: true}, nil
					})
			}()
			defer func() {
				cancel()
				select {
				case err := <-stopped:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(5 * time.Second):
					t.Error("participant did not stop")
				}
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("first handler did not start")
			}
			if reason == "fence" {
				fence, err = store.AcquireFence(t.Context(), "replacement")
				if err != nil {
					t.Fatal(err)
				}
			} else {
				revoked := first
				revoked.ID = "revoked"
				revoked.ExpiresAt = time.Now().Add(-time.Second)
				version, err = control.Put(t.Context(), store, control.Assignments, "worker", version, fence, revoked)
				if err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Fatal("old execution did not join")
			}
			recovery := first
			recovery.ID, recovery.Fence, recovery.ExpiresAt = "recovery", fence, time.Now().Add(5*time.Second)
			if _, err := control.Put(t.Context(), store, control.Assignments, "worker", version, fence, recovery); err != nil {
				t.Fatal(err)
			}
			wait, done := context.WithTimeout(t.Context(), 5*time.Second)
			defer done()
			completion, err := control.Wait[control.Completion](wait, store, control.Completions, recovery.ID, 0)
			if err != nil || !completion.Value.Complete {
				t.Fatalf("recovery completion = %+v, %v", completion, err)
			}
			old, err := control.Read[control.Completion](t.Context(), store, control.Completions, first.ID)
			if err != nil || old.Version != 0 {
				t.Fatalf("stale execution reported completion = %+v, %v", old, err)
			}
		})
	}
}
