package db

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

func commitLock(deployment string) int64 {
	sum := sha256.Sum256([]byte("hearsay/commit/" + deployment))
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

// CommitBarrier excludes eligible business commits through the durable ownership transition.
// It is invoked only for persisted outstanding or incomplete handoffs.
func CommitBarrier(pool *pgxpool.Pool) inbox.CommitBarrier {
	return func(ctx context.Context, deployment string, transition func() error) error {
		ctx = WithWake(ctx, OwnershipRecovery)
		telemetry.Logger(ctx).InfoContext(ctx, "recovering ownership commits", "wake_reason", "ownership_commit_recovery")
		tx, err := pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("beginning ownership commit recovery: %w", err)
		}
		defer rollback(ctx, tx)
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", commitLock(deployment)); err != nil {
			return fmt.Errorf("excluding ownership commits: %w", err)
		}
		return transition()
	}
}

func rollback(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}

type admittedTx struct {
	pgx.Tx
	reservation *control.CommitReservation
	uncertain   bool
	finished    bool
}

// Begin begins an outer transaction with commit exclusion for admitted contexts.
// The shared lock precedes business row/artifact locks and lasts through COMMIT or ROLLBACK.
func Begin(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions) (pgx.Tx, error) {
	return begin(ctx, pool.BeginTx, opts)
}

// BeginOn retains admitted outer transaction exclusion on an acquired connection.
func BeginOn(ctx context.Context, conn *pgxpool.Conn, opts pgx.TxOptions) (pgx.Tx, error) {
	return begin(ctx, conn.BeginTx, opts)
}

func begin(ctx context.Context, start func(context.Context, pgx.TxOptions) (pgx.Tx, error), opts pgx.TxOptions) (pgx.Tx, error) {
	reservation, err := control.ReserveCommit(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := start(ctx, opts)
	if err != nil {
		if reservation != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			err = errors.Join(err, reservation.Finish(cleanup))
		}
		return nil, fmt.Errorf("beginning business transaction: %w", err)
	}
	if reservation == nil {
		return tx, nil
	}
	admitted := &admittedTx{Tx: tx, reservation: reservation}
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock_shared($1)", commitLock(reservation.Permit.Deployment)); err == nil {
		err = reservation.Validate(ctx)
	}
	if err != nil {
		rollback(ctx, admitted)
		return nil, fmt.Errorf("admitting business transaction: %w", err)
	}
	return admitted, nil
}

// InTransaction commits the outer transaction only while its durable admission remains valid.
func InTransaction(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	tx, err := Begin(ctx, pool, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer rollback(ctx, tx)
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (t *admittedTx) Commit(ctx context.Context) error {
	if t.finished || t.uncertain {
		return pgx.ErrTxClosed
	}
	if err := t.reservation.Validate(ctx); err != nil {
		return err
	}
	err := t.Tx.Commit(ctx)
	if err != nil && !errors.Is(err, pgx.ErrTxCommitRollback) {
		t.uncertain = true
		return fmt.Errorf("committing admitted transaction; reservation retained: %w", err)
	}
	t.finished = true
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return errors.Join(err, t.reservation.Finish(cleanup))
}

func (t *admittedTx) Rollback(ctx context.Context) error {
	err := t.Tx.Rollback(ctx)
	if t.finished || t.uncertain {
		return err
	}
	if err != nil {
		return err
	}
	t.finished = true
	return t.reservation.Finish(ctx)
}
