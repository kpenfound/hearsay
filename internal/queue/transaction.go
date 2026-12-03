package queue

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
)

type activeJobKey struct{}

// InJobTransaction applies a handler's writes only while its job attempt still
// owns a live lease. The row lock excludes reclamation until commit. Direct
// synchronous callers without a worker job use an ordinary transaction.
func InJobTransaction(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	if err := control.Check(ctx); err != nil {
		return err
	}
	return db.InTransaction(ctx, pool, func(tx pgx.Tx) error {
		job, active := ctx.Value(activeJobKey{}).(Job)
		if active {
			var id int64
			err := tx.QueryRow(ctx, `
SELECT id FROM queue_job WHERE id = $1 AND attempt = $2 AND state = 'running'
  AND lease_expires_at > clock_timestamp() FOR UPDATE`, job.ID, job.Attempt).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("writing %s: job lease was lost", job)
			}
			if err != nil {
				return fmt.Errorf("locking %s for writing: %w", job, err)
			}
		}
		if err := fn(tx); err != nil {
			return err
		}
		return control.Check(ctx)
	})
}
