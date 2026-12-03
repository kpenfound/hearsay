package queue

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler runs one job. It is the part the queue does not own: what a
// `distill` or an `assert` job does belongs to the service that owns the kind.
//
// Returning nil marks the job done. Returning an error schedules a retry, or
// fails the job for good once its attempts are spent; the error's message is
// stored on the row and logged, so it says what went wrong and carries no
// document text, no prompt and no completion.
//
// A handler must be safe to run twice on the same job. Delivery is
// at-least-once: a worker that dies mid-job leaves a job that is reclaimed and
// run again, and that is the semantics the queue chose knowing both of
// Hearsay's workers are idempotent. The exception is a job whose target has
// another job pending by then: that one does the work, and this one is marked
// done as superseded rather than run again.
//
// The context is cancelled when the worker is shutting down and when the
// job's lease has been lost to another worker, which is the signal to stop
// working on it: another worker is already running it.
type Handler func(ctx context.Context, job Job) error

// Worker drains one kind during admission and owns every handler and heartbeat.
type Worker struct {
	client  *Client
	handler Handler
}

// NewWorker builds a bounded consumer for one kind. The caller owns the pool.
func NewWorker(pool *pgxpool.Pool, cfg Config, handler Handler) (*Worker, error) {
	client, err := New(pool, cfg)
	if err != nil {
		return nil, err
	}
	if handler == nil {
		return nil, fmt.Errorf("%w: a %s worker has no handler", ErrInvalidJob, client.cfg.Kind.Name)
	}
	return &Worker{client: client, handler: handler}, nil
}
