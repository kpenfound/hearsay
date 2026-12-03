package control

import (
	"context"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Append commits one idempotent acceptance through the owner.
func (c *Client) Append(ctx context.Context, a inbox.AppendRequest) (out inbox.Receipt, err error) {
	err = c.call(ctx, request{Operation: "append", Append: a}, &out)
	return
}

// Accept commits work and checkpoints atomically through the owner.
func (c *Client) Accept(ctx context.Context, b inbox.Batch) (out inbox.BatchResult, err error) {
	err = c.call(ctx, request{Operation: "accept", Batch: b}, &out)
	return
}

// CaptureCutoff persists a stable cutoff for the supplied window identity.
func (c *Client) CaptureCutoff(ctx context.Context, window string) (out uint64, err error) {
	err = c.call(ctx, request{Operation: "cutoff", Key: window}, &out)
	return
}

// PendingThrough reads a bounded ordered replay page.
func (c *Client) PendingThrough(ctx context.Context, cutoff, after uint64, limit int) (out []inbox.Record, err error) {
	err = c.call(ctx, request{Operation: "pending", Cutoff: cutoff, After: after, Limit: limit}, &out)
	return
}

// RecordOutcome persists confirmed replay evidence through the owner.
func (c *Client) RecordOutcome(ctx context.Context, o inbox.OutcomeRequest) error {
	return c.call(ctx, request{Operation: "outcome", Outcome: o}, nil)
}

// LookupReceipt requires the authenticated caller's owner scope.
func (c *Client) LookupReceipt(ctx context.Context, owner, receipt string) (out inbox.Record, err error) {
	err = c.call(ctx, request{Operation: "lookup", Owner: owner, Receipt: receipt}, &out)
	return
}

// LoadState reads local checkpoint or coordination state.
func (c *Client) LoadState(ctx context.Context, namespace, key string) (out inbox.State, err error) {
	err = c.call(ctx, request{Operation: "state", Namespace: namespace, Key: key}, &out)
	return
}

// WaitState waits without database polling for a later state version.
func (c *Client) WaitState(ctx context.Context, namespace, key string, after uint64) (out inbox.State, err error) {
	err = c.call(ctx, request{Operation: "wait", Namespace: namespace, Key: key, After: after}, &out)
	return
}

// AcquireFence obtains an idempotent ownership token.
func (c *Client) AcquireFence(ctx context.Context, acquisition string) (out uint64, err error) {
	err = c.call(ctx, request{Operation: "fence", Key: acquisition}, &out)
	return
}

// Prune expires resolved outcomes without evicting pending records.
func (c *Client) Prune(ctx context.Context, now time.Time) (out int, err error) {
	err = c.call(ctx, request{Operation: "prune", Now: now}, &out)
	return
}

// Stats returns local backlog without Postgres.
func (c *Client) Stats(ctx context.Context) (out inbox.Stats, err error) {
	err = c.call(ctx, request{Operation: "stats"}, &out)
	return
}

var _ inbox.Backend = (*Client)(nil)

// ReserveCommit persists a transaction identity through the private owner.
func (c *Client) ReserveCommit(ctx context.Context, r inbox.CommitRequest) (out inbox.CommitPermit, err error) {
	err = c.call(ctx, request{Operation: "commit_reserve", Commit: r}, &out)
	return
}

// ValidateCommit checks a reservation while its transaction holds the shared lock.
func (c *Client) ValidateCommit(ctx context.Context, p inbox.CommitPermit) error {
	return c.call(ctx, request{Operation: "commit_validate", Permit: p}, nil)
}

// ReleaseCommit records known transaction completion idempotently.
func (c *Client) ReleaseCommit(ctx context.Context, p inbox.CommitPermit) error {
	return c.call(ctx, request{Operation: "commit_release", Permit: p}, nil)
}

// Compact removes resolved payloads under atomically checked cleanup admission.
func (c *Client) Compact(ctx context.Context, proof inbox.Batch, cutoff uint64) (out int, err error) {
	err = c.call(ctx, request{Operation: "compact", Batch: proof, Cutoff: cutoff}, &out)
	return
}
