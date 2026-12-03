//go:build integration

package queue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/queue"
)

func TestHousekeepingPreservesResolvedFailureEvidence(t *testing.T) {
	for _, recovered := range []bool{false, true} {
		name := "unresolved"
		if recovered {
			name = "recovered"
		}
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			kind := newKind(t, false)
			worker, err := queue.NewWorker(pool, queue.Config{Kind: kind, MaxAttempts: 1, Retention: time.Hour},
				func(context.Context, queue.Job) error {
					if !recovered {
						return errors.New("provider unavailable")
					}
					return nil
				})
			if err != nil {
				t.Fatal(err)
			}
			client := newClient(t, queue.Config{Kind: kind, MaxAttempts: 1})
			enqueue(t, pool, queue.Request{Kind: kind, TargetID: "target"})
			jobs := claim(t, client)
			if len(jobs) != 1 {
				t.Fatalf("initial claim = %+v", jobs)
			}
			state, _, err := client.Fail(t.Context(), jobs[0], errors.New("provider unavailable"))
			if err != nil || state != queue.StateFailed {
				t.Fatalf("initial failure = %s, %v", state, err)
			}
			if recovered {
				for range 2 {
					enqueue(t, pool, queue.Request{Kind: kind, TargetID: "target"})
					result, err := worker.Drain(t.Context())
					if err != nil || !result.Complete() {
						t.Fatalf("recovery drain = %+v, %v", result, err)
					}
				}
			}
			enqueue(t, pool, queue.Request{Kind: kind, TargetID: "unrelated"})
			unrelated := claim(t, client)
			if len(unrelated) != 1 {
				t.Fatalf("unrelated claim = %+v", unrelated)
			}
			if ok, err := client.Complete(t.Context(), unrelated[0]); err != nil || !ok {
				t.Fatalf("complete unrelated job = %v, %v", ok, err)
			}
			if _, err := pool.Exec(t.Context(), "UPDATE queue_job SET finished_at = now() - interval '2 hours' WHERE kind = $1 AND state = 'done'", kind.Name); err != nil {
				t.Fatal(err)
			}
			result, err := worker.Maintain(t.Context())
			if err != nil || result.Complete() != recovered {
				t.Fatalf("housekeeping after %s = %+v, %v", name, result, err)
			}
			stats, err := client.Stats(t.Context())
			wantDone := int64(0)
			if recovered {
				wantDone = 1
			}
			if err != nil || stats.Failed != 1 || stats.Done != wantDone {
				t.Fatalf("retained evidence = %+v, %v, want one failure and %d success", stats, err, wantDone)
			}
		})
	}
}
