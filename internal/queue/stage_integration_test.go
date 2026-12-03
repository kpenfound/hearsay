//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/queue"
)

func TestStageLossRollsBackBusinessWrites(t *testing.T) {
	for _, reason := range []string{"revocation", "fence", "expiry"} {
		t.Run(reason, func(t *testing.T) {
			pool := dbtest.Pool(t)
			kind := newKind(t, false)
			backend := controltest.Open(t)
			fence, err := backend.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
				Stage: control.Assert, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			if reason == "expiry" {
				a.ExpiresAt = time.Now().Add(time.Second)
			}
			version, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, 0, fence, a)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			written := make(chan error, 1)
			stopped := make(chan error, 1)
			go func() {
				stopped <- control.RunParticipant(ctx, backend, a.Participant, []control.Stage{control.Assert},
					func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
						err := queue.InJobTransaction(ctx, pool, func(tx pgx.Tx) error {
							if _, err := queue.Enqueue(ctx, tx, queue.Request{Kind: kind, TargetID: "business-write"}); err != nil {
								return err
							}
							switch reason {
							case "revocation":
								revoked := a
								revoked.ID = "replacement"
								_, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, version, fence, revoked)
								return err
							case "fence":
								_, err := backend.AcquireFence(t.Context(), "replacement")
								return err
							case "expiry":
								<-ctx.Done()
							}
							return nil
						})
						written <- err
						return control.StageResult{Complete: err == nil}, err
					})
			}()
			select {
			case err := <-written:
				if err == nil {
					t.Fatal("business writes committed after admission was lost")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("admitted transaction did not stop")
			}
			cancel()
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("participant retained work after cancellation")
			}
			client, err := queue.New(pool, queue.Config{Kind: kind})
			if err != nil {
				t.Fatal(err)
			}
			stats, err := client.Stats(t.Context())
			if err != nil || stats.Pending != 0 || stats.Done != 0 || stats.Running != 0 {
				t.Fatalf("rolled-back stage work = %+v, %v", stats, err)
			}
			completion, err := control.Read[control.Completion](t.Context(), backend, control.Completions, a.ID)
			if err != nil || completion.Value.Complete {
				t.Fatalf("lost admission completion = %+v, %v", completion, err)
			}
		})
	}
}

func TestDrainCannotCompleteWithoutStatusEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{"unknown status", false},
		{"cancelled admission", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := queue.DrainResult{}
			if tc.cancel {
				worker, err := queue.NewWorker(dbtest.Pool(t), queue.Config{Kind: newKind(t, false)},
					func(context.Context, queue.Job) error { t.Error("unadmitted job ran"); return nil })
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				result, err = worker.Drain(ctx)
				if err == nil {
					t.Fatal("cancelled drain did not report its error")
				}
			}
			if result.Complete() {
				t.Fatalf("unobserved queue reported completion: %+v", result)
			}
		})
	}
}
