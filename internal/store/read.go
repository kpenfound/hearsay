package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/client"
)

const documentColumns = `d.id, d.source, d.artifact, d.kind, d.entity, d.title, d.summary, d.outcome, d.open_questions, d.url, d.author,
  d.created_at, d.updated_at, d.record_id, d.needs_model, d.distilled_record, d.distilled_at, d.model, d.endpoint, d.prompt_version,
  d.context_tokens, d.input_chars, d.truncated_chars, d.attempts, d.prompt_tokens, d.completion_tokens, d.duration_ms`

func scanDocument(row pgx.Row, extra ...any) (client.Document, error) {
	var (
		doc         client.Document
		questions   []byte
		recordID    int64
		needsModel  bool
		distilled   *int64
		distilledAt *time.Time
		dist        client.Distillation
	)
	dest := append([]any{&doc.ID, &doc.Source, &doc.Artifact, &doc.Kind, &doc.Entity, &doc.Title, &doc.Summary, &doc.Outcome, &questions,
		&doc.URL, &doc.Author, &doc.CreatedAt, &doc.UpdatedAt, &recordID, &needsModel, &distilled, &distilledAt, &dist.Model, &dist.Endpoint,
		&dist.PromptVersion, &dist.ContextTokens, &dist.InputChars, &dist.TruncatedChars, &dist.Attempts, &dist.PromptTokens,
		&dist.CompletionTokens, &dist.DurationMS}, extra...)
	if err := row.Scan(dest...); err != nil {
		return client.Document{}, err
	}
	if err := json.Unmarshal(questions, &doc.OpenQuestions); err != nil {
		return client.Document{}, fmt.Errorf("decoding the open questions of %s: %w", doc.ID, err)
	}
	if doc.OpenQuestions == nil {
		doc.OpenQuestions = []string{}
	}
	doc.Record = RecordID(recordID)
	doc.Pending = needsModel && (distilled == nil || *distilled != recordID)
	if distilledAt != nil {
		dist.At = *distilledAt
		doc.Distillation = &dist
	}
	return doc, nil
}

// Document reads one document with its text, from one of sources.
func (s *Store) Document(ctx context.Context, sources []string, id string) (client.Document, error) {
	var text string
	doc, err := scanDocument(s.pool.QueryRow(ctx, `SELECT `+documentColumns+`, d.raw_text FROM documents d WHERE d.id = $1 AND d.source = ANY($2)`,
		id, sources), &text)
	if errors.Is(err, pgx.ErrNoRows) {
		return client.Document{}, ErrNotFound
	}
	if err != nil {
		return client.Document{}, fmt.Errorf("reading document %s: %w", id, err)
	}
	doc.Text = text
	return doc, nil
}

// Record reads one L0 record from one of sources.
func (s *Store) Record(ctx context.Context, sources []string, id string) (client.StoredRecord, error) {
	n, ok := ParseRecordID(id)
	if !ok {
		return client.StoredRecord{}, ErrNotFound
	}
	rec := client.StoredRecord{ID: id}
	var body []byte
	err := s.pool.QueryRow(ctx, `SELECT source, artifact, kind, poster, current, deleted, redacted, occurred_at, received_at, body
FROM records WHERE id = $1 AND source = ANY($2)`, n, sources).Scan(&rec.Source, &rec.Artifact, &rec.Kind, &rec.Poster,
		&rec.Current, &rec.Deleted, &rec.Redacted, &rec.OccurredAt, &rec.ReceivedAt, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return client.StoredRecord{}, ErrNotFound
	}
	if err != nil {
		return client.StoredRecord{}, fmt.Errorf("reading record %s: %w", id, err)
	}
	rec.Body = body
	return rec, nil
}

// Revisions lists every record of the artifact a document was built from,
// newest first.
func (s *Store) Revisions(ctx context.Context, source, artifact string) ([]client.StoredRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, kind, poster, current, deleted, redacted, occurred_at, received_at
FROM records WHERE source = $1 AND artifact = $2 ORDER BY id DESC`, source, artifact)
	if err != nil {
		return nil, fmt.Errorf("listing the records of %s: %w", artifact, err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (client.StoredRecord, error) {
		rec := client.StoredRecord{Source: source, Artifact: artifact, Body: json.RawMessage(`{}`)}
		var id int64
		err := row.Scan(&id, &rec.Kind, &rec.Poster, &rec.Current, &rec.Deleted, &rec.Redacted, &rec.OccurredAt, &rec.ReceivedAt)
		rec.ID = RecordID(id)
		return rec, err
	})
}

// Filter selects documents: from Sources, optionally within Scope, of the
// given Kinds, distilled by one Model, and active in the window Since to
// Until.
type Filter struct {
	Sources []string
	Scope   Scope
	Kinds   []string
	Model   string
	Since   time.Time
	Until   time.Time
	Limit   int
}

func (f Filter) where() *where {
	w := &where{}
	w.add("d.source = ANY(?)", f.Sources)
	w.scope("d.entity", f.Scope)
	if len(f.Kinds) > 0 {
		w.add("d.kind = ANY(?)", f.Kinds)
	}
	if f.Model != "" {
		w.add("d.model = ?", f.Model)
	}
	if !f.Since.IsZero() {
		w.add("d.updated_at >= ?", f.Since)
	}
	if !f.Until.IsZero() {
		w.add("d.created_at < ?", f.Until)
	}
	return w
}

// Line is the one line a listing shows for a document: its summary once it
// has one, and its title until then.
func Line(doc client.Document) string {
	if doc.Summary != "" {
		return clip(doc.Summary, 240)
	}
	return doc.Title
}

func item(doc client.Document) client.Item {
	it := client.Item{ID: doc.ID, Kind: doc.Kind, Entity: doc.Entity, Title: doc.Title, Line: Line(doc), UpdatedAt: doc.UpdatedAt, Pending: doc.Pending}
	if doc.Distillation != nil {
		it.Model = doc.Distillation.Model
	}
	return it
}

// Documents lists the documents a filter selects, most recently active
// first, and reports whether more matched than Limit.
func (s *Store) Documents(ctx context.Context, f Filter) ([]client.Document, bool, error) {
	w := f.where()
	rows, err := s.pool.Query(ctx, `SELECT `+documentColumns+` FROM documents d WHERE `+w.sql()+
		` ORDER BY d.updated_at DESC, d.id LIMIT `+w.arg(f.Limit+1), w.args...)
	if err != nil {
		return nil, false, fmt.Errorf("listing documents: %w", err)
	}
	docs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (client.Document, error) { return scanDocument(row) })
	if err != nil {
		return nil, false, fmt.Errorf("listing documents: %w", err)
	}
	if len(docs) > f.Limit {
		return docs[:f.Limit], true, nil
	}
	return docs, false, nil
}

// Search ranks the documents a filter selects against a full-text query.
func (s *Store) Search(ctx context.Context, f Filter, query string) (client.SearchResult, error) {
	w := f.where()
	q := w.arg(query)
	rows, err := s.pool.Query(ctx, `SELECT `+documentColumns+`, ts_rank_cd(d.fts, q.q) AS score
FROM documents d, websearch_to_tsquery('english', `+q+`) AS q(q)
WHERE d.fts @@ q.q AND `+w.sql()+` ORDER BY score DESC, d.updated_at DESC, d.id LIMIT `+w.arg(f.Limit+1), w.args...)
	if err != nil {
		return client.SearchResult{}, fmt.Errorf("searching: %w", err)
	}
	hits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (client.Hit, error) {
		var score float64
		doc, err := scanDocument(row, &score)
		return client.Hit{Item: item(doc), Score: score}, err
	})
	if err != nil {
		return client.SearchResult{}, fmt.Errorf("searching: %w", err)
	}
	result := client.SearchResult{Documents: hits}
	if len(hits) > f.Limit {
		result.Documents, result.Truncated = hits[:f.Limit], true
	}
	if result.Documents == nil {
		result.Documents = []client.Hit{}
	}
	return result, nil
}

// Items turns documents into listing lines.
func Items(docs []client.Document) []client.Item {
	items := make([]client.Item, len(docs))
	for i, doc := range docs {
		items[i] = item(doc)
	}
	return items
}

// Entities lists the entities of sources within scope: a project with its
// workstreams, or a workstream with its project.
func (s *Store) Entities(ctx context.Context, sources []string, scope Scope) ([]client.Entity, error) {
	w := &where{}
	w.add("e.source = ANY(?)", sources)
	if scope.Workstream != "" {
		w.add("e.id = ANY(?)", []string{scope.Entity(), client.EntityID(scope.Source, scope.Project, "")})
	} else {
		w.scope("e.id", scope)
	}
	rows, err := s.pool.Query(ctx, `SELECT e.id, e.source, e.kind, e.parent, e.name, e.description, e.state, e.status, e.url, e.updated_at,
  (SELECT count(*) FROM documents d WHERE d.source = e.source AND d.entity = e.id),
  (SELECT count(*) FROM decisions c WHERE c.source = e.source AND c.entity = e.id)
FROM entities e WHERE `+w.sql()+` ORDER BY e.id LIMIT 500`, w.args...)
	if err != nil {
		return nil, fmt.Errorf("listing entities: %w", err)
	}
	entities, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (client.Entity, error) {
		var e client.Entity
		err := row.Scan(&e.ID, &e.Source, &e.Kind, &e.Parent, &e.Name, &e.Description, &e.State, &e.Status, &e.URL, &e.UpdatedAt, &e.Documents, &e.Decisions)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("listing entities: %w", err)
	}
	return entities, nil
}

const decisionColumns = `c.id, c.source, c.project, c.entity, c.document_id, c.context, c.outcome, c.rationale, c.rejected_options, c.decider,
  c.poster, c.author, c.supersedes, c.question, c.pull_request, c.spec_document, c.decided_at,
  coalesce((SELECT n.id FROM decisions n WHERE n.source = c.source AND n.project = c.project AND n.supersedes = c.id
            ORDER BY n.decided_at DESC, n.id LIMIT 1), '')`

func scanDecision(row pgx.CollectableRow) (client.Decision, error) {
	var d client.Decision
	var rejected []byte
	if err := row.Scan(&d.ID, &d.Source, &d.Project, &d.Entity, &d.Document, &d.Context, &d.Outcome, &d.Rationale, &rejected, &d.Decider,
		&d.Poster, &d.Author, &d.Supersedes, &d.Question, &d.PullRequest, &d.SpecDocument, &d.DecidedAt, &d.SupersededBy); err != nil {
		return client.Decision{}, err
	}
	if err := json.Unmarshal(rejected, &d.RejectedOptions); err != nil {
		return client.Decision{}, fmt.Errorf("decoding the rejected options of %s: %w", d.ID, err)
	}
	if scope, ok := ParseEntity(d.Entity); ok {
		d.Workstream = scope.Workstream
	}
	d.Status = client.DecisionCurrent
	if d.SupersededBy != "" {
		d.Status = client.DecisionSuperseded
	}
	return d, nil
}

// Decisions lists the decisions of sources within scope, newest first. A
// workstream's list also holds its project's decisions, marked inherited.
func (s *Store) Decisions(ctx context.Context, sources []string, scope Scope, limit int) ([]client.Decision, error) {
	w := &where{}
	w.add("c.source = ANY(?)", sources)
	own := scope.Entity()
	if scope.Workstream != "" {
		w.add("c.entity = ANY(?)", []string{own, client.EntityID(scope.Source, scope.Project, "")})
	} else {
		w.scope("c.entity", scope)
	}
	rows, err := s.pool.Query(ctx, `SELECT `+decisionColumns+` FROM decisions c WHERE `+w.sql()+
		` ORDER BY c.decided_at DESC, c.id LIMIT `+w.arg(limit), w.args...)
	if err != nil {
		return nil, fmt.Errorf("listing decisions: %w", err)
	}
	decisions, err := pgx.CollectRows(rows, scanDecision)
	if err != nil {
		return nil, fmt.Errorf("listing decisions: %w", err)
	}
	for i := range decisions {
		decisions[i].Inherited = scope.Workstream != "" && decisions[i].Entity != own
	}
	return decisions, nil
}

// History returns the chain of decisions the decision document id belongs
// to, oldest first: every decision linked to it by what each supersedes, and
// every decision of its project that answers the same question.
func (s *Store) History(ctx context.Context, sources []string, documentID string) (client.History, error) {
	var source, project string
	err := s.pool.QueryRow(ctx, `SELECT source, project FROM decisions WHERE document_id = $1 AND source = ANY($2)`,
		documentID, sources).Scan(&source, &project)
	if errors.Is(err, pgx.ErrNoRows) {
		return client.History{}, ErrNotFound
	}
	if err != nil {
		return client.History{}, fmt.Errorf("reading the decision of %s: %w", documentID, err)
	}
	rows, err := s.pool.Query(ctx, `SELECT `+decisionColumns+` FROM decisions c WHERE c.source = $1 AND c.project = $2`, source, project)
	if err != nil {
		return client.History{}, fmt.Errorf("reading the decisions of project %s: %w", project, err)
	}
	all, err := pgx.CollectRows(rows, scanDecision)
	if err != nil {
		return client.History{}, fmt.Errorf("reading the decisions of project %s: %w", project, err)
	}
	return client.History{Decisions: chain(all, documentID)}, nil
}

func chain(all []client.Decision, documentID string) []client.Decision {
	linked := map[string][]string{}
	link := func(a, b string) {
		linked[a] = append(linked[a], b)
		linked[b] = append(linked[b], a)
	}
	byQuestion := map[string]string{}
	var pending []string
	for _, d := range all {
		if d.Supersedes != "" {
			link(d.ID, d.Supersedes)
		}
		if d.Question != "" {
			if first, ok := byQuestion[d.Question]; ok {
				link(d.ID, first)
			} else {
				byQuestion[d.Question] = d.ID
			}
		}
		if d.Document == documentID {
			pending = append(pending, d.ID)
		}
	}
	in := map[string]bool{}
	for len(pending) > 0 {
		id := pending[0]
		pending = pending[1:]
		if !in[id] {
			in[id] = true
			pending = append(pending, linked[id]...)
		}
	}
	out := []client.Decision{}
	for _, d := range all {
		if in[d.ID] {
			out = append(out, d)
		}
	}
	slices.SortFunc(out, func(a, b client.Decision) int {
		if c := a.DecidedAt.Compare(b.DecidedAt); c != 0 {
			return c
		}
		return cmpString(a.ID, b.ID)
	})
	return out
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Questions lists the open questions of the documents a filter selects,
// most recent document first.
func (s *Store) Questions(ctx context.Context, f Filter) ([]client.Question, error) {
	w := f.where()
	w.add("d.open_questions <> '[]'::jsonb")
	rows, err := s.pool.Query(ctx, `SELECT d.id, d.open_questions FROM documents d WHERE `+w.sql()+
		` ORDER BY d.updated_at DESC, d.id LIMIT `+w.arg(f.Limit), w.args...)
	if err != nil {
		return nil, fmt.Errorf("listing open questions: %w", err)
	}
	defer rows.Close()
	out := []client.Question{}
	for rows.Next() {
		var id string
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, fmt.Errorf("listing open questions: %w", err)
		}
		var lines []string
		if err := json.Unmarshal(raw, &lines); err != nil {
			return nil, fmt.Errorf("decoding the open questions of %s: %w", id, err)
		}
		for _, line := range lines {
			out = append(out, client.Question{Line: line, Document: id})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("listing open questions: %w", err)
	}
	return out, nil
}
