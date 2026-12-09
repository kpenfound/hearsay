package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/client"
)

// Pace is how long a changed document waits for a model: Quiet after its
// last change, and never longer than MaxDelay after its first.
type Pace struct {
	Quiet    time.Duration
	MaxDelay time.Duration
}

const (
	maxTitleRunes   = 120
	maxSummaryRunes = 600
)

// Post stores one validated record posted to a source and rebuilds what is
// derived from it, in one transaction. A record Hearsay already holds
// unchanged writes nothing.
func (s *Store) Post(ctx context.Context, source, poster string, rec client.Record, pace Pace) (client.PostResult, error) {
	artifact, err := rec.Artifact()
	if err != nil {
		return client.PostResult{}, err
	}
	body, err := json.Marshal(rec)
	if err != nil {
		return client.PostResult{}, fmt.Errorf("encoding the record: %w", err)
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	docID := DocumentID(source, artifact)

	var result client.PostResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, source+":"+rec.Project); err != nil {
			return fmt.Errorf("locking the project: %w", err)
		}
		var current struct {
			id      int64
			digest  string
			deleted bool
		}
		err := tx.QueryRow(ctx, `SELECT id, digest, deleted FROM records WHERE source = $1 AND artifact = $2 AND current`,
			source, artifact).Scan(&current.id, &current.digest, &current.deleted)
		held := err == nil
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("reading the current record: %w", err)
		}
		if rec.Deleted && (!held || current.deleted) {
			return nil
		}
		if held && !rec.Deleted && !current.deleted && current.digest == digest {
			result = client.PostResult{Record: RecordID(current.id), Document: docID}
			return nil
		}
		if rec.Kind == client.KindDecision && !rec.Deleted {
			if err := checkDecision(ctx, tx, source, artifact, rec); err != nil {
				return err
			}
		}
		occurred := rec.UpdatedAt
		if occurred.IsZero() {
			occurred = rec.CreatedAt
		}
		if occurred.IsZero() {
			occurred = time.Now()
		}
		if _, err := tx.Exec(ctx, `UPDATE records SET current = false WHERE source = $1 AND artifact = $2 AND current`, source, artifact); err != nil {
			return fmt.Errorf("retiring the earlier record: %w", err)
		}
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO records (source, artifact, kind, project, workstream, poster, body, digest, deleted, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10) RETURNING id`,
			source, artifact, rec.Kind, rec.Project, rec.Workstream, poster, body, digest, rec.Deleted, occurred).Scan(&id); err != nil {
			return fmt.Errorf("writing the record: %w", err)
		}
		result = client.PostResult{Record: RecordID(id), Stored: true}
		if rec.Deleted {
			return removeDerived(ctx, tx, source, artifact)
		}
		result.Document = docID
		return derive(ctx, tx, source, poster, artifact, id, occurred, rec, pace)
	})
	return result, err
}

func checkDecision(ctx context.Context, tx pgx.Tx, source, artifact string, rec client.Record) error {
	var heldAt string
	err := tx.QueryRow(ctx, `SELECT artifact FROM decisions WHERE source = $1 AND project = $2 AND id = $3`,
		source, rec.Project, rec.Decision).Scan(&heldAt)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("reading the held decision: %w", err)
	}
	if err == nil && heldAt != artifact {
		return fmt.Errorf("%w: decision %s is already held elsewhere in project %s", ErrConflict, rec.Decision, rec.Project)
	}
	next := rec.Supersedes
	for range 1000 {
		if next == "" {
			return nil
		}
		if next == rec.Decision {
			return fmt.Errorf("%w: decision %s would supersede itself through %s", ErrConflict, rec.Decision, rec.Supersedes)
		}
		err := tx.QueryRow(ctx, `SELECT supersedes FROM decisions WHERE source = $1 AND project = $2 AND id = $3`,
			source, rec.Project, next).Scan(&next)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("following the superseded decisions: %w", err)
		}
	}
	return fmt.Errorf("%w: the chain decision %s supersedes is too long", ErrConflict, rec.Decision)
}

func removeDerived(ctx context.Context, tx pgx.Tx, source, artifact string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM documents WHERE source = $1 AND artifact = $2`, source, artifact); err != nil {
		return fmt.Errorf("removing the document: %w", err)
	}
	if strings.Contains(artifact, ":") {
		return nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM entities WHERE id = $1`, "work:"+source+":"+artifact); err != nil {
		return fmt.Errorf("removing the entity: %w", err)
	}
	return nil
}

func derive(ctx context.Context, tx pgx.Tx, source, poster, artifact string, recordID int64, occurred time.Time, rec client.Record, pace Pace) error {
	entity := rec.Entity(source)
	docID := DocumentID(source, artifact)
	var title, summary, outcome, text string
	needsModel := false
	switch rec.Kind {
	case client.KindProject, client.KindWorkstream:
		title, summary, text = rec.Name, clip(rec.Description, maxSummaryRunes), rec.Description
		parent := ""
		if rec.Kind == client.KindWorkstream {
			parent = client.EntityID(source, rec.Project, "")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO entities (id, source, kind, parent, name, description, state, status, url, record_id, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (id) DO UPDATE SET name = excluded.name, description = excluded.description, state = excluded.state,
  status = excluded.status, url = excluded.url, record_id = excluded.record_id, updated_at = excluded.updated_at`,
			entity, source, rec.Kind, parent, rec.Name, rec.Description, rec.State, rec.Status, rec.URL, recordID, occurred); err != nil {
			return fmt.Errorf("writing the entity: %w", err)
		}
	case client.KindUpdate:
		title, text, needsModel = firstLine(rec.Text), rec.Text, true
	case client.KindDocument:
		title, text, needsModel = rec.Name, rec.Body, true
	case client.KindDecision:
		title, summary, outcome, text = firstLine(rec.Outcome), rec.Outcome, rec.Outcome, decisionText(rec)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO documents (id, source, artifact, record_id, kind, entity, title, summary, outcome, raw_text, url, author, created_at, updated_at, needs_model)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
ON CONFLICT (id) DO UPDATE SET record_id = excluded.record_id, entity = excluded.entity, title = excluded.title,
  raw_text = excluded.raw_text, url = excluded.url, author = excluded.author, created_at = excluded.created_at,
  updated_at = excluded.updated_at, needs_model = excluded.needs_model,
  summary = CASE WHEN excluded.needs_model THEN documents.summary ELSE excluded.summary END,
  outcome = CASE WHEN excluded.needs_model THEN documents.outcome ELSE excluded.outcome END`,
		docID, source, artifact, recordID, rec.Kind, entity, title, summary, outcome, text, rec.URL, rec.Author, rec.CreatedAt, occurred, needsModel); err != nil {
		return fmt.Errorf("writing the document: %w", err)
	}
	if rec.Kind == client.KindDecision {
		rejected, err := json.Marshal(append([]string{}, rec.RejectedOptions...))
		if err != nil {
			return fmt.Errorf("encoding the rejected options: %w", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO decisions (source, project, id, artifact, entity, document_id, record_id, context, outcome, rationale,
  rejected_options, decider, poster, author, supersedes, question, pull_request, spec_document, decided_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13, $14, $15, $16, $17, $18, $19, $20)
ON CONFLICT (source, project, id) DO UPDATE SET entity = excluded.entity, record_id = excluded.record_id, context = excluded.context,
  outcome = excluded.outcome, rationale = excluded.rationale, rejected_options = excluded.rejected_options, decider = excluded.decider,
  poster = excluded.poster, author = excluded.author, supersedes = excluded.supersedes, question = excluded.question,
  pull_request = excluded.pull_request, spec_document = excluded.spec_document, decided_at = excluded.decided_at, updated_at = excluded.updated_at`,
			source, rec.Project, rec.Decision, artifact, entity, docID, recordID, rec.Context, rec.Outcome, rec.Rationale, rejected,
			rec.Decider, poster, rec.Author, rec.Supersedes, rec.Question, rec.PullRequest, rec.SpecDocument, rec.CreatedAt, occurred); err != nil {
			return fmt.Errorf("writing the decision: %w", err)
		}
	}
	if !needsModel {
		return nil
	}
	return enqueue(ctx, tx, source, docID, pace)
}

func enqueue(ctx context.Context, tx pgx.Tx, source, docID string, pace Pace) error {
	if _, err := tx.Exec(ctx, `INSERT INTO jobs (source, document_id, due_at)
VALUES ($1, $2, now() + make_interval(secs => $3))
ON CONFLICT (document_id) DO UPDATE SET state = 'pending', attempts = 0, last_error = '', locked_until = NULL,
  enqueued_at = CASE WHEN jobs.state = 'pending' THEN jobs.enqueued_at ELSE now() END,
  due_at = LEAST(now() + make_interval(secs => $3),
                 CASE WHEN jobs.state = 'pending' THEN jobs.enqueued_at ELSE now() END + make_interval(secs => $4))`,
		source, docID, pace.Quiet.Seconds(), pace.MaxDelay.Seconds()); err != nil {
		return fmt.Errorf("queueing the document for distillation: %w", err)
	}
	return nil
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return clip(strings.TrimSpace(strings.TrimLeft(line, "# ")), maxTitleRunes)
}

func clip(s string, runes int) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) <= runes {
		return s
	}
	return strings.TrimSpace(string([]rune(s)[:runes-1])) + "…"
}

func decisionText(rec client.Record) string {
	var b strings.Builder
	section := func(heading, text string) {
		if strings.TrimSpace(text) == "" {
			return
		}
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(heading + ": " + strings.TrimSpace(text))
	}
	section("Context", rec.Context)
	section("Outcome", rec.Outcome)
	section("Rationale", rec.Rationale)
	section("Rejected", strings.Join(rec.RejectedOptions, "; "))
	section("Decided by", rec.Decider)
	return b.String()
}
