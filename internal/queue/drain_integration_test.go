//go:build integration

package queue_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/queue"
)

func TestDrainAccountsForDelayedAndFailedWork(t *testing.T) {
	for _, tc := range []struct {
		name         string
		delay        time.Duration
		debounce     bool
		fail         bool
		attempts     int
		wantComplete bool
	}{
		{"due", 0, false, false, 3, true},
		{"debounced", 100 * time.Millisecond, true, false, 3, true},
		{"beyond admission", time.Hour, false, false, 3, false},
		{"retry", 0, false, true, 3, false},
		{"terminal failure", 0, false, true, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			kind := newKind(t, false)
			req := queue.Request{Kind: kind, TargetID: "target", Delay: tc.delay}
			if tc.debounce {
				req.Delay = 0
				req.Debounce = &queue.Debounce{Quiet: tc.delay, Max: tc.delay}
			}
			enqueued, err := queue.Enqueue(t.Context(), pool, req)
			if err != nil || !enqueued.Stored {
				t.Fatalf("Enqueue = %+v, %v", enqueued, err)
			}
			var calls atomic.Int64
			worker, err := queue.NewWorker(pool, queue.Config{Kind: kind, MaxAttempts: tc.attempts,
				Backoff: time.Hour, MaxBackoff: time.Hour},
				func(context.Context, queue.Job) error {
					calls.Add(1)
					if tc.fail {
						return errors.New("retryable provider outage")
					}
					return nil
				})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			result, err := worker.Drain(ctx)
			if err != nil || result.Complete() != tc.wantComplete {
				t.Fatalf("Drain = %+v, %v, want complete %v", result, err, tc.wantComplete)
			}
			if tc.wantComplete && (result.Completed != 1 || calls.Load() != 1) {
				t.Fatalf("successful drain = %+v, calls %d", result, calls.Load())
			}
			if tc.name == "beyond admission" && (calls.Load() != 0 || result.Pending != 1 || result.RetryAt.IsZero()) {
				t.Fatalf("delayed drain = %+v, calls %d", result, calls.Load())
			}
			if tc.name == "retry" && (result.Retried != 1 || result.Pending != 1 || result.RetryAt.IsZero()) {
				t.Fatalf("retry evidence = %+v", result)
			}
			if tc.name == "terminal failure" && result.Failed != 1 {
				t.Fatalf("failure evidence = %+v", result)
			}
		})
	}
}

func TestDrainKeepsConcurrencyAndHeartbeats(t *testing.T) {
	for _, serialized := range []bool{false, true} {
		name := "parallel"
		concurrency := 2
		if serialized {
			name, concurrency = "serialized", 1
		}
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			kind := newKind(t, serialized)
			for _, target := range []string{"one", "two"} {
				key := ""
				if serialized {
					key = "scope"
				}
				if _, err := queue.Enqueue(t.Context(), pool, queue.Request{Kind: kind, TargetID: target, SerialKey: key}); err != nil {
					t.Fatal(err)
				}
			}
			release := make(chan struct{})
			started := make(chan struct{}, 2)
			var active, peak atomic.Int64
			worker, err := queue.NewWorker(pool, queue.Config{Kind: kind, Concurrency: concurrency, Lease: 600 * time.Millisecond},
				func(ctx context.Context, _ queue.Job) error {
					n := active.Add(1)
					defer active.Add(-1)
					for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
					}
					started <- struct{}{}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
						return nil
					}
				})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type outcome struct {
				result queue.DrainResult
				err    error
			}
			drained := make(chan outcome, 1)
			go func() { result, err := worker.Drain(ctx); drained <- outcome{result, err} }()
			for range concurrency {
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal("admitted handlers did not start")
				}
			}
			client, _ := queue.New(pool, queue.Config{Kind: kind})
			deadline := time.NewTimer(time.Second)
			defer deadline.Stop()
			select {
			case <-ctx.Done():
				t.Fatal("active lease did not survive")
			case <-deadline.C:
			}
			reclaimed, err := client.Reclaim(t.Context())
			if err != nil || reclaimed.Total() != 0 {
				t.Fatalf("Reclaim during active work = %+v, %v", reclaimed, err)
			}
			close(release)
			got := <-drained
			if got.err != nil || !got.result.Complete() || got.result.Completed != 2 || peak.Load() != int64(concurrency) {
				t.Fatalf("Drain = %+v, %v, peak %d", got.result, got.err, peak.Load())
			}
		})
	}
}

func TestDrainCancellationLeavesRecoverableWork(t *testing.T) {
	for _, reclaimed := range []bool{false, true} {
		name := "cancellation"
		if reclaimed {
			name = "reclaimed"
		}
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			kind := newKind(t, false)
			if _, err := queue.Enqueue(t.Context(), pool, queue.Request{Kind: kind, TargetID: "target"}); err != nil {
				t.Fatal(err)
			}
			started := make(chan queue.Job, 1)
			release := make(chan struct{})
			var guarded atomic.Bool
			worker, err := queue.NewWorker(pool, queue.Config{Kind: kind, Lease: time.Second},
				func(ctx context.Context, job queue.Job) error {
					started <- job
					<-release
					err := queue.InJobTransaction(ctx, pool, func(tx pgx.Tx) error {
						guarded.Store(true)
						return nil
					})
					if err == nil {
						return nil
					}
					return err
				})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := make(chan error, 1)
			go func() { _, err := worker.Drain(ctx); stopped <- err }()
			job := <-started
			if reclaimed {
				if _, err := pool.Exec(t.Context(), "UPDATE queue_job SET lease_expires_at = now() - interval '1 second' WHERE id = $1", job.ID); err != nil {
					t.Fatal(err)
				}
				client, _ := queue.New(pool, queue.Config{Kind: kind})
				r, err := client.Reclaim(t.Context())
				if err != nil || r.Pending != 1 {
					t.Fatalf("Reclaim = %+v, %v", r, err)
				}
			} else {
				cancel()
			}
			close(release)
			select {
			case err := <-stopped:
				if err == nil {
					t.Fatal("lost attempt reported a successful drain")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("cancelled drain retained a handler or heartbeat")
			}
			if guarded.Load() {
				t.Fatal("lost job entered its business write transaction")
			}
			client, _ := queue.New(pool, queue.Config{Kind: kind})
			stats, err := client.Stats(t.Context())
			if err != nil || stats.Done != 0 {
				t.Fatalf("lost attempt stats = %+v, %v", stats, err)
			}
		})
	}
}

func TestDrainRecoversAbandonedJobsAndStopsMaintenance(t *testing.T) {
	pool := dbtest.Pool(t)
	kind := newKind(t, false)
	if _, err := queue.Enqueue(t.Context(), pool, queue.Request{Kind: kind, TargetID: "abandoned"}); err != nil {
		t.Fatal(err)
	}
	client, _ := queue.New(pool, queue.Config{Kind: kind, Lease: time.Second})
	jobs, err := client.Claim(t.Context())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Claim = %+v, %v", jobs, err)
	}
	if _, err := pool.Exec(t.Context(), "UPDATE queue_job SET lease_expires_at = now() - interval '1 second' WHERE id = $1", jobs[0].ID); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	worker, err := queue.NewWorker(pool, queue.Config{Kind: kind}, func(context.Context, queue.Job) error { calls.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := worker.Drain(ctx)
	if err != nil || !result.Complete() || calls.Load() != 1 {
		t.Fatalf("Drain abandoned = %+v, %v", result, err)
	}
	if _, err := queue.Enqueue(t.Context(), pool, queue.Request{Kind: kind, TargetID: "later"}); err != nil {
		t.Fatal(err)
	}
	poll.Until(t, "later work to remain pending", func() bool {
		stats, err := client.Stats(t.Context())
		return err == nil && stats.Pending == 1
	})
	if calls.Load() != 1 {
		t.Fatal("worker ran later work without another drain")
	}
}
