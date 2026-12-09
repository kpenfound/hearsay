package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/client"
)

// Sources reports what each of the named sources holds and how much of it
// is waiting for a model.
func (s *Store) Sources(ctx context.Context, names []string) ([]client.SourceStatus, error) {
	out := make([]client.SourceStatus, 0, len(names))
	for _, name := range names {
		st := client.SourceStatus{Name: name}
		err := s.pool.QueryRow(ctx, `SELECT
  (SELECT count(*) FROM records WHERE source = $1),
  (SELECT count(*) FROM documents WHERE source = $1),
  (SELECT count(*) FROM decisions WHERE source = $1),
  (SELECT max(received_at) FROM records WHERE source = $1),
  (SELECT count(*) FROM jobs WHERE source = $1 AND state = 'pending'),
  (SELECT count(*) FROM jobs WHERE source = $1 AND state = 'failed')`, name).
			Scan(&st.Records, &st.Documents, &st.Decisions, &st.LastActivity, &st.Pending, &st.Failed)
		if err != nil {
			return nil, fmt.Errorf("reading the status of source %s: %w", name, err)
		}
		out = append(out, st)
	}
	return out, nil
}

// Queue reports the distillation queue of sources: how many documents wait,
// since when, and which gave up.
func (s *Store) Queue(ctx context.Context, sources []string) (pending int, oldest *time.Time, failed []client.FailedJob, err error) {
	if err = s.pool.QueryRow(ctx, `SELECT count(*), min(enqueued_at) FROM jobs WHERE state = 'pending' AND source = ANY($1)`,
		sources).Scan(&pending, &oldest); err != nil {
		return 0, nil, nil, fmt.Errorf("reading the queue: %w", err)
	}
	rows, err := s.pool.Query(ctx, `SELECT document_id, attempts, last_error FROM jobs WHERE state = 'failed' AND source = ANY($1)
ORDER BY id LIMIT 100`, sources)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("reading the failed jobs: %w", err)
	}
	failed, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (client.FailedJob, error) {
		var f client.FailedJob
		err := row.Scan(&f.Document, &f.Attempts, &f.Reason)
		return f, err
	})
	if err != nil {
		return 0, nil, nil, fmt.Errorf("reading the failed jobs: %w", err)
	}
	return pending, oldest, failed, nil
}

// Delete is the owner's deletion of one artifact, named by a document or
// record id: every record of it loses its body, and everything derived from
// it is removed. The ids, times and kinds of the records stay.
func (s *Store) Delete(ctx context.Context, sources []string, id string) (client.Deleted, error) {
	var out client.Deleted
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		source, artifact, ok := ParseDocumentID(id)
		if n, isRecord := ParseRecordID(id); isRecord {
			err := tx.QueryRow(ctx, `SELECT source, artifact FROM records WHERE id = $1`, n).Scan(&source, &artifact)
			ok = err == nil
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("reading record %s: %w", id, err)
			}
		}
		if !ok || !contains(sources, source) {
			return ErrNotFound
		}
		tag, err := tx.Exec(ctx, `UPDATE records SET body = '{}'::jsonb, digest = '', redacted = true, deleted = deleted OR current
WHERE source = $1 AND artifact = $2`, source, artifact)
		if err != nil {
			return fmt.Errorf("redacting the records of %s: %w", artifact, err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		out = client.Deleted{Source: source, Artifact: artifact, Records: int(tag.RowsAffected())}
		return removeDerived(ctx, tx, source, artifact)
	})
	return out, err
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// Redistill queues again every distilled document of sources that model and
// promptVersion produced. An empty model or prompt version matches any.
func (s *Store) Redistill(ctx context.Context, sources []string, model, promptVersion string) (int, error) {
	tag, err := s.pool.Exec(ctx, `INSERT INTO jobs (source, document_id, due_at)
SELECT source, id, now() FROM documents
WHERE needs_model AND source = ANY($1) AND ($2 = '' OR model = $2) AND ($3 = '' OR prompt_version = $3)
ON CONFLICT (document_id) DO UPDATE SET state = 'pending', attempts = 0, last_error = '', locked_until = NULL,
  due_at = now(), enqueued_at = now()`, sources, strings.TrimSpace(model), strings.TrimSpace(promptVersion))
	if err != nil {
		return 0, fmt.Errorf("queueing documents to distill again: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
