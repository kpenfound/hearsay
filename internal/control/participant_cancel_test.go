package control_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestParticipantShutdownAtControlIO(t *testing.T) {
	for _, boundary := range []string{"assignment wait", "completion read", "execution read", "lease put", "execution wait", "completion report"} {
		t.Run(boundary, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				cancel   bool
				deadline bool
				failure  error
				want     error
			}{
				{name: "parent cancellation", cancel: true, failure: context.Canceled},
				{name: "parent deadline", deadline: true, failure: context.DeadlineExceeded},
				{name: "backend cancellation", failure: context.Canceled, want: context.Canceled},
				{name: "backend failure", failure: inbox.ErrStorage, want: inbox.ErrStorage},
				{name: "backend failure during cancellation", cancel: true, failure: inbox.ErrStorage, want: inbox.ErrStorage},
			} {
				t.Run(tc.name, func(t *testing.T) {
					store, err := inbox.Open(t.Context(), options(t.TempDir()))
					if err != nil {
						t.Fatal(err)
					}
					defer store.Close()
					fence, err := store.AcquireFence(t.Context(), "coordinator")
					if err != nil {
						t.Fatal(err)
					}
					a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
						Fence: fence, Stage: control.Assert, ExpiresAt: time.Now().Add(time.Minute)}
					if _, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a); err != nil {
						t.Fatal(err)
					}
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					if tc.deadline {
						var expire context.CancelFunc
						ctx, expire = context.WithTimeout(ctx, time.Second)
						defer expire()
					}
					reached := false
					backend := participantIOFailure{Backend: store, boundary: boundary,
						fail: func(ctx context.Context) error {
							reached = true
							if tc.cancel {
								cancel()
							}
							if tc.deadline {
								<-ctx.Done()
							}
							return fmt.Errorf("control operation interrupted: %w", tc.failure)
						}}
					var calls atomic.Int64
					started, joined := make(chan struct{}, 2), make(chan struct{}, 2)
					handle := func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
						calls.Add(1)
						started <- struct{}{}
						defer func() { joined <- struct{}{} }()
						if boundary == "execution wait" {
							<-ctx.Done()
						}
						return control.StageResult{Complete: true}, nil
					}
					var ownerStopped chan error
					joinOwner := func() {
						if ownerStopped == nil {
							return
						}
						cancel()
						select {
						case err := <-ownerStopped:
							if err != nil {
								t.Errorf("owning replica = %v, want nil", err)
							}
						case <-time.After(5 * time.Second):
							t.Error("owning replica did not join on cancellation")
						}
						ownerStopped = nil
					}
					if boundary == "execution wait" {
						ownerStopped = make(chan error, 1)
						stopped := ownerStopped
						go func() {
							stopped <- control.RunParticipant(ctx, store, a.Participant, []control.Stage{control.Assert}, handle)
						}()
						defer joinOwner()
						select {
						case <-started:
						case <-time.After(5 * time.Second):
							t.Fatal("owning replica did not start its handler")
						}
					}
					err = control.RunParticipant(ctx, backend, a.Participant, []control.Stage{control.Assert}, handle)
					joinOwner()
					if !reached {
						t.Fatal("participant did not reach the controlled IO boundary")
					}
					if (tc.want == nil && err != nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
						t.Fatalf("RunParticipant = %v, want %v", err, tc.want)
					}
					var wantCalls int64
					if boundary == "completion report" || boundary == "execution wait" {
						wantCalls = 1
						select {
						case <-joined:
						default:
							t.Fatal("participant returned before its handler joined")
						}
					}
					if calls.Load() != wantCalls {
						t.Fatalf("handler calls = %d, want %d", calls.Load(), wantCalls)
					}
					completion, err := control.Read[control.Completion](t.Context(), store, control.Completions, a.ID)
					if err != nil || completion.Version != 0 {
						t.Fatalf("interrupted stage completion = %+v, %v, want no committed completion", completion, err)
					}
				})
			}
		})
	}
}

type participantIOFailure struct {
	inbox.Backend
	boundary string
	fail     func(context.Context) error
}

func (b participantIOFailure) LoadState(ctx context.Context, namespace, key string) (inbox.State, error) {
	boundary := "execution read"
	if namespace == control.Completions {
		boundary = "completion read"
	}
	if namespace != control.Assignments && b.boundary == boundary {
		return inbox.State{}, b.fail(ctx)
	}
	return b.Backend.LoadState(ctx, namespace, key)
}

func (b participantIOFailure) WaitState(ctx context.Context, namespace, key string, after uint64) (inbox.State, error) {
	boundary := "execution wait"
	if namespace == control.Assignments {
		boundary = "assignment wait"
	}
	if b.boundary == boundary {
		return inbox.State{}, b.fail(ctx)
	}
	return b.Backend.WaitState(ctx, namespace, key, after)
}

func (b participantIOFailure) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	boundary := "lease put"
	if len(batch.Changes) > 1 {
		boundary = "completion report"
	}
	if b.boundary == boundary {
		return inbox.BatchResult{}, b.fail(ctx)
	}
	return b.Backend.Accept(ctx, batch)
}
