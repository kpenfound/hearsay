package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
)

// Writer returns resolved outcomes only after confirmed Postgres commit.
type Writer interface {
	Commit(context.Context, inbox.Record) (inbox.Outcome, error)
}

// ReplayHandler applies source-specific payloads in the receipt's transaction.
type ReplayHandler func(context.Context, pgx.Tx, string, Envelope) (inbox.Outcome, error)

// PostgresWriter couples replay identity, L0 events and transactional job effects.
type PostgresWriter struct {
	Pool   *pgxpool.Pool
	Replay ReplayHandler
}

// Commit recovers an earlier commit before attempting the same mutation.
func (w *PostgresWriter) Commit(ctx context.Context, record inbox.Record) (inbox.Outcome, error) {
	env, err := Decode(record)
	if err != nil {
		return inbox.Outcome{}, err
	}
	return l0.Replay(ctx, w.Pool, record, func(ctx context.Context, tx pgx.Tx) (inbox.Outcome, error) {
		if record.Kind != EventKind {
			if w.Replay == nil {
				return inbox.Outcome{}, errors.New("no replay handler for accepted source work")
			}
			return w.Replay(ctx, tx, record.Kind, env)
		}
		var ev connector.Event
		if err := json.Unmarshal(env.Payload, &ev); err != nil {
			return inbox.Outcome{}, fmt.Errorf("decoding accepted event: %w", err)
		}
		if ev.Source != env.Source {
			return inbox.Outcome{}, connector.ErrForeignSource
		}
		appended, err := l0.New(tx).Append(ctx, ev)
		switch {
		case errors.Is(err, l0.ErrRewrite):
			return inbox.Outcome{Status: inbox.Terminal, Code: "rewrite"}, nil
		case err != nil:
			return inbox.Outcome{}, err
		case appended.Dropped != "":
			return inbox.Outcome{Status: inbox.Terminal, Code: "deleted", Reference: appended.ID}, nil
		case appended.Stored:
			return inbox.Outcome{Status: inbox.Committed, Code: "stored", Reference: appended.ID}, nil
		default:
			return inbox.Outcome{Status: inbox.Committed, Code: "unchanged", Reference: appended.ID}, nil
		}
	})
}

// ReplayGuard holds or rechecks mutation fences through commit and local outcome.
// Returning an error leaves the record unresolved; security owners supply this hook.
type ReplayGuard func(context.Context, inbox.Record, func(context.Context) error) error

// Drainer replays ingestion records in sequence order through a fixed durable cutoff.
type Drainer struct {
	// KindPrefix selects the records owned by this drainer; empty selects ingest.*.
	KindPrefix string
	// Reconcile checks durable security completion before admitting a replay pass.
	Reconcile func(context.Context) error
	Backend   inbox.Backend
	Writer    Writer
	Guard     ReplayGuard
}

func (d *Drainer) owns(kind string) bool {
	prefix := d.KindPrefix
	if prefix == "" {
		prefix = "ingest."
	}
	return strings.HasPrefix(kind, prefix)
}

// DrainResult reports this pass's confirmed outcomes and the remaining barrier.
// Committed and Terminal count this pass; Unresolved counts all remaining ingestion.
type DrainResult struct {
	Cutoff     uint64 `json:"cutoff"`
	Verified   bool   `json:"verified"`
	Committed  int    `json:"committed"`
	Terminal   int    `json:"terminal"`
	Unresolved int    `json:"unresolved"`
}

// Complete requires positive resolution of every captured ingestion record.
func (r DrainResult) Complete() bool { return r.Verified && r.Unresolved == 0 }

// DrainThrough stops at the first unresolved ingestion to preserve source order.
// It never infers completion from a retryable failure or from a partially read page.
func (d *Drainer) DrainThrough(ctx context.Context, cutoff, fence uint64) (DrainResult, error) {
	result := DrainResult{Cutoff: cutoff, Unresolved: 1}
	if d.Reconcile != nil {
		if err := d.Reconcile(ctx); err != nil {
			return result, err
		}
	}
	var after uint64
	var failure error
	for {
		records, err := d.Backend.PendingThrough(ctx, cutoff, after, 128)
		if err != nil {
			return result, fmt.Errorf("reading ingestion batch: %w", err)
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if !d.owns(record.Kind) {
				continue
			}
			var out inbox.Outcome
			apply := func(ctx context.Context) error {
				current, err := d.Backend.LookupReceipt(ctx, record.Owner, record.Receipt.ID)
				if err != nil {
					return err
				}
				if current.Outcome.Resolved() {
					out = current.Outcome
					return nil
				}
				out, err = d.Writer.Commit(ctx, record)
				if err != nil {
					return fmt.Errorf("writing accepted ingestion: %w", err)
				}
				if !out.Resolved() {
					return errors.New("writer did not confirm an ingestion outcome")
				}
				if err := d.Backend.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: record.Receipt.ID, Outcome: out, Fence: fence}); err != nil {
					return fmt.Errorf("recording committed ingestion outcome: %w", err)
				}
				return nil
			}
			if d.Guard != nil {
				err = d.Guard(ctx, record, apply)
			} else {
				err = apply(ctx)
			}
			if err != nil {
				failure = err
				if markErr := d.Backend.RecordOutcome(ctx, inbox.OutcomeRequest{
					Receipt: record.Receipt.ID, Outcome: inbox.Outcome{Status: inbox.Retryable, Code: "replay_failed"}, Fence: fence,
				}); markErr != nil {
					failure = errors.Join(failure, fmt.Errorf("recording retryable ingestion: %w", markErr))
				}
				break
			}
			if out.Status == inbox.Committed {
				result.Committed++
			} else {
				result.Terminal++
			}
		}
		if failure != nil {
			break
		}
	}
	unresolved, err := d.unresolved(ctx, cutoff)
	if err != nil {
		return result, errors.Join(failure, err)
	}
	result.Unresolved = unresolved
	result.Verified = failure == nil
	return result, failure
}

func (d *Drainer) unresolved(ctx context.Context, cutoff uint64) (int, error) {
	var after uint64
	count := 0
	for {
		records, err := d.Backend.PendingThrough(ctx, cutoff, after, 128)
		if err != nil {
			return 0, fmt.Errorf("checking ingestion barrier: %w", err)
		}
		if len(records) == 0 {
			return count, nil
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if d.owns(record.Kind) {
				count++
			}
		}
	}
}
