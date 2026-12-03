package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// DrainResult records committed job outcomes and work that still blocks completion.
type DrainResult struct {
	Observed  bool      `json:"observed"`
	Completed int64     `json:"completed"`
	Retried   int64     `json:"retried"`
	Failed    int64     `json:"failed"`
	Pending   int64     `json:"pending"`
	Running   int64     `json:"running"`
	RetryAt   time.Time `json:"retry_at,omitempty"`
}

// Complete reports whether every job has a confirmed successful outcome.
func (r DrainResult) Complete() bool {
	return r.Observed && r.Pending == 0 && r.Running == 0 && r.Failed == 0
}

const drainStatusSQL = `
SELECT count(*) FILTER (WHERE state = 'pending'),
       count(*) FILTER (WHERE state = 'running'),
       count(*) FILTER (WHERE state = 'failed' AND NOT EXISTS (
           SELECT 1 FROM queue_job newer WHERE newer.kind = queue_job.kind
             AND newer.target_id = queue_job.target_id AND newer.id > queue_job.id AND newer.state = 'done' AND newer.last_error IS NULL)),
       count(*) FILTER (WHERE state = 'pending' AND attempt > 0),
       min(run_after) FILTER (WHERE state = 'pending'),
       min(lease_expires_at) FILTER (WHERE state = 'running')
FROM queue_job WHERE kind = $1`

func (c *Client) drainStatus(ctx context.Context, result *DrainResult) (int64, error) {
	result.Observed = false
	if err := control.Check(ctx); err != nil {
		return 0, err
	}
	var retries int64
	var pending, running *time.Time
	err := c.pool.QueryRow(ctx, drainStatusSQL, c.cfg.Kind.Name).
		Scan(&result.Pending, &result.Running, &result.Failed, &retries, &pending, &running)
	if err != nil {
		return 0, fmt.Errorf("reading %s drain status: %w", c.cfg.Kind.Name, err)
	}
	result.Observed = true
	result.RetryAt = time.Time{}
	for _, at := range []*time.Time{pending, running} {
		if at != nil && (result.RetryAt.IsZero() || at.Before(result.RetryAt)) {
			result.RetryAt = at.UTC()
		}
	}
	return retries, nil
}

// Drain processes admitted work without a listener or an idle maintenance loop.
// It waits for initial debounce/delay deadlines inside ctx's admission, but returns
// retries and externally held jobs to the coordinator. All owned handlers and
// heartbeats have stopped before it returns. Cancellation leaves unreported jobs
// for lease recovery; it never uses a detached context to report their completion.
func (w *Worker) Drain(ctx context.Context) (DrainResult, error) {
	var result DrainResult
	maintained := time.Time{}
	for {
		if err := control.Check(ctx); err != nil {
			return result, err
		}
		if time.Since(maintained) >= w.client.cfg.MaintenanceInterval {
			if _, err := w.client.Reclaim(ctx); err != nil {
				return result, err
			}
			if _, err := w.client.Purge(ctx); err != nil {
				return result, err
			}
			maintained = time.Now()
		}
		jobs, err := w.client.Claim(ctx)
		if err != nil {
			return result, err
		}
		if len(jobs) != 0 {
			batch, err := w.drainBatch(ctx, jobs)
			result.Completed += batch.Completed
			result.Retried += batch.Retried
			if err != nil {
				return result, err
			}
			if batch.Retried == 0 && batch.Failed == 0 {
				continue
			}
		}
		retries, err := w.client.drainStatus(ctx, &result)
		if err != nil {
			return result, err
		}
		if result.Complete() || retries > 0 || result.Failed > 0 || result.Running > 0 {
			return result, nil
		}
		if deadline, ok := ctx.Deadline(); ok && !result.RetryAt.Before(deadline) {
			return result, nil
		}
		timer := time.NewTimer(time.Until(result.RetryAt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return result, ctx.Err()
		case <-timer.C:
		}
	}
}

func (w *Worker) drainBatch(ctx context.Context, jobs []Job) (DrainResult, error) {
	var wg sync.WaitGroup
	results := make([]DrainResult, len(jobs))
	errs := make([]error, len(jobs))
	for i, job := range jobs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = w.drainOne(ctx, job)
		}()
	}
	wg.Wait()
	var result DrainResult
	for _, r := range results {
		result.Completed += r.Completed
		result.Retried += r.Retried
		result.Failed += r.Failed
	}
	return result, errors.Join(errs...)
}

func (w *Worker) drainOne(ctx context.Context, job Job) (DrainResult, error) {
	ctx = telemetry.With(ctx, "job_kind", job.Kind.Name, "job_id", job.ID, "job_attempt", job.Attempt)
	ctx = context.WithValue(ctx, activeJobKey{}, job)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	lease := make(chan error, 1)
	go func() {
		tick := time.NewTicker(w.client.cfg.HeartbeatInterval())
		defer tick.Stop()
		for {
			select {
			case <-run.Done():
				lease <- nil
				return
			case <-tick.C:
			}
			held, err := w.client.Heartbeat(run, job)
			if err != nil || !held {
				if run.Err() != nil {
					lease <- nil
					return
				}
				cancel()
				if err == nil {
					err = fmt.Errorf("job %s lease was lost", job)
				}
				lease <- err
				return
			}
		}
	}()
	cause := w.handler(run, job)
	runErr := run.Err()
	cancel()
	leaseErr := <-lease
	if err := errors.Join(ctx.Err(), runErr, leaseErr); err != nil {
		return DrainResult{}, err
	}
	if err := control.Check(ctx); err != nil {
		return DrainResult{}, err
	}
	if cause == nil {
		applied, err := w.client.Complete(ctx, job)
		if err != nil {
			return DrainResult{}, err
		}
		if !applied {
			return DrainResult{}, fmt.Errorf("completing %s: job was reclaimed", job)
		}
		return DrainResult{Completed: 1}, nil
	}
	state, _, err := w.client.Fail(ctx, job, cause)
	if err != nil {
		return DrainResult{}, err
	}
	switch state {
	case StateDone:
		return DrainResult{Completed: 1}, nil
	case StatePending:
		return DrainResult{Retried: 1}, nil
	case StateFailed:
		return DrainResult{Failed: 1}, nil
	default:
		return DrainResult{}, fmt.Errorf("failing %s: job was reclaimed", job)
	}
}

// Maintain reclaims expired leases, purges retained successes and reports remaining
// work during an admitted housekeeping stage.
func (w *Worker) Maintain(ctx context.Context) (DrainResult, error) {
	var result DrainResult
	if err := control.Check(ctx); err != nil {
		return result, err
	}
	if _, err := w.client.Reclaim(ctx); err != nil {
		return result, err
	}
	if _, err := w.client.Purge(ctx); err != nil {
		return result, err
	}
	_, err := w.client.drainStatus(ctx, &result)
	return result, err
}
