package l0

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// Replay commits the receipt outcome with its event and job effects.
// A receipt reused with different accepted bytes is refused. Retrying a confirmed
// commit returns its recorded outcome without applying the mutation again.
// The pool boundary ensures this is a database commit, never a savepoint release.
func Replay(ctx context.Context, pool *pgxpool.Pool, record inbox.Record, apply func(context.Context, pgx.Tx) (inbox.Outcome, error)) (inbox.Outcome, error) {
	if err := control.Check(ctx); err != nil {
		return inbox.Outcome{}, err
	}
	tx, err := db.Begin(ctx, pool, pgx.TxOptions{})
	if err != nil {
		return inbox.Outcome{}, fmt.Errorf("beginning ingestion replay: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	key := sha256.Sum256([]byte("hearsay/ingestion/" + record.Receipt.ID))
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(binary.BigEndian.Uint64(key[:8]))); err != nil {
		return inbox.Outcome{}, fmt.Errorf("locking ingestion receipt: %w", err)
	}
	raw, err := json.Marshal(record.AppendRequest)
	if err != nil {
		return inbox.Outcome{}, fmt.Errorf("hashing accepted work: %w", err)
	}
	sum := sha256.Sum256(raw)
	var hash, encoded []byte
	err = tx.QueryRow(ctx, "SELECT payload_hash, outcome FROM ingestion_replay WHERE receipt = $1", record.Receipt.ID).Scan(&hash, &encoded)
	switch {
	case err == nil:
		if !bytes.Equal(hash, sum[:]) {
			return inbox.Outcome{}, fmt.Errorf("replaying changed acceptance: %w", inbox.ErrConflict)
		}
		var out inbox.Outcome
		if err := json.Unmarshal(encoded, &out); err != nil {
			return inbox.Outcome{}, fmt.Errorf("decoding committed replay outcome: %w", err)
		}
		return out, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return inbox.Outcome{}, fmt.Errorf("reading ingestion replay: %w", err)
	}
	out, err := apply(ctx, tx)
	if err != nil {
		return inbox.Outcome{}, err
	}
	if !out.Resolved() {
		return inbox.Outcome{}, errors.New("ingestion replay returned an unresolved outcome")
	}
	encoded, err = json.Marshal(out)
	if err != nil {
		return inbox.Outcome{}, fmt.Errorf("encoding ingestion outcome: %w", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO ingestion_replay (receipt, payload_hash, outcome) VALUES ($1, $2, $3)", record.Receipt.ID, sum[:], encoded); err != nil {
		return inbox.Outcome{}, fmt.Errorf("recording ingestion replay: %w", err)
	}
	if err := control.Check(ctx); err != nil {
		return inbox.Outcome{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return inbox.Outcome{}, fmt.Errorf("committing ingestion replay: %w", err)
	}
	return out, nil
}
