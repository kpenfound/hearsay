package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/client"
)

// Job is one document claimed for distillation, with the text to distill.
type Job struct {
	ID         int64
	DocumentID string
	Source     string
	Kind       string
	Title      string
	Text       string
	RecordID   int64
	Attempt    int
	EnqueuedAt time.Time
	lock       time.Time
}

// Claim takes the next due document of sources off the queue for lockFor.
// It returns nil when none is due. A job whose worker stopped is claimed
// again once its lock has run out.
func (s *Store) Claim(ctx context.Context, sources []string, lockFor time.Duration) (*Job, error) {
	var job Job
	err := s.pool.QueryRow(ctx, `UPDATE jobs j SET locked_until = now() + make_interval(secs => $2), attempts = j.attempts + 1
FROM documents d
WHERE d.id = j.document_id AND j.id = (
  SELECT id FROM jobs WHERE state = 'pending' AND source = ANY($1) AND due_at <= now()
    AND (locked_until IS NULL OR locked_until < now())
  ORDER BY due_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING j.id, j.document_id, j.source, j.attempts, j.enqueued_at, j.locked_until, d.kind, d.title, d.raw_text, d.record_id`,
		sources, lockFor.Seconds()).Scan(&job.ID, &job.DocumentID, &job.Source, &job.Attempt, &job.EnqueuedAt, &job.lock,
		&job.Kind, &job.Title, &job.Text, &job.RecordID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claiming a document to distill: %w", err)
	}
	return &job, nil
}

// Distilled is what a model made of one document, and how.
type Distilled struct {
	Summary       string
	Outcome       string
	OpenQuestions []string
	By            client.Distillation
}

// Complete stores a job's distillation and takes the job off the queue. A
// document revised while the model ran keeps its job, and the stale answer
// is not stored.
func (s *Store) Complete(ctx context.Context, job *Job, out Distilled) error {
	questions, err := json.Marshal(append([]string{}, out.OpenQuestions...))
	if err != nil {
		return fmt.Errorf("encoding the open questions: %w", err)
	}
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE documents SET summary = $3, outcome = $4, open_questions = $5::jsonb, distilled_record = $2,
  distilled_at = now(), model = $6, endpoint = $7, prompt_version = $8, context_tokens = $9, input_chars = $10, truncated_chars = $11,
  attempts = $12, prompt_tokens = $13, completion_tokens = $14, duration_ms = $15
WHERE id = $1 AND record_id = $2`,
			job.DocumentID, job.RecordID, out.Summary, out.Outcome, questions, out.By.Model, out.By.Endpoint, out.By.PromptVersion,
			out.By.ContextTokens, out.By.InputChars, out.By.TruncatedChars, out.By.Attempts, out.By.PromptTokens, out.By.CompletionTokens,
			out.By.DurationMS); err != nil {
			return fmt.Errorf("storing the distillation of %s: %w", job.DocumentID, err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND locked_until = $2`, job.ID, job.lock); err != nil {
			return fmt.Errorf("finishing the job for %s: %w", job.DocumentID, err)
		}
		return nil
	})
}

// Fail records why a job's attempt failed and when to try again. It reports
// whether the job gave up, having used every attempt.
func (s *Store) Fail(ctx context.Context, job *Job, reason string, attempts int, retryIn time.Duration) (bool, error) {
	var state string
	err := s.pool.QueryRow(ctx, `UPDATE jobs SET last_error = $3, locked_until = NULL, due_at = now() + make_interval(secs => $5),
  state = CASE WHEN attempts >= $4 THEN 'failed' ELSE 'pending' END
WHERE id = $1 AND locked_until = $2 RETURNING state`, job.ID, job.lock, reason, attempts, retryIn.Seconds()).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("recording the failed attempt for %s: %w", job.DocumentID, err)
	}
	return state == "failed", nil
}
