package client

import (
	"encoding/json"
	"time"
)

// Document is one L1 document: what Hearsay holds about one record. A
// project, workstream or decision is described from its own fields. An
// update or a document record is distilled by a model, and Distillation says
// which one and how.
type Document struct {
	ID       string `json:"id"`
	Source   string `json:"source"`
	Artifact string `json:"artifact"`
	Kind     string `json:"kind"`
	Entity   string `json:"entity"`
	Title    string `json:"title"`
	// Summary, Outcome and OpenQuestions are the distillation. They are
	// empty on a document a model has not distilled yet.
	Summary       string   `json:"summary"`
	Outcome       string   `json:"outcome,omitempty"`
	OpenQuestions []string `json:"open_questions"`
	// Text is the record's own words. Listings and search leave it out.
	Text      string    `json:"text,omitempty"`
	URL       string    `json:"url,omitempty"`
	Author    string    `json:"author,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	// Record is the id of the L0 record the document was built from.
	Record string `json:"record"`
	// Pending reports that a model has yet to distill the document's current
	// text.
	Pending      bool          `json:"pending,omitempty"`
	Distillation *Distillation `json:"distillation,omitempty"`
}

// Distillation records what produced a document's summary.
type Distillation struct {
	Model            string    `json:"model"`
	Endpoint         string    `json:"endpoint"`
	PromptVersion    string    `json:"prompt_version"`
	ContextTokens    int       `json:"context_tokens"`
	InputChars       int       `json:"input_chars"`
	TruncatedChars   int       `json:"truncated_chars"`
	Attempts         int       `json:"attempts"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	DurationMS       int64     `json:"duration_ms"`
	At               time.Time `json:"at"`
}

// StoredRecord is one L0 record: a revision of what an agent posted.
type StoredRecord struct {
	ID         string    `json:"id"`
	Source     string    `json:"source"`
	Artifact   string    `json:"artifact"`
	Kind       string    `json:"kind"`
	Poster     string    `json:"poster"`
	Current    bool      `json:"current"`
	Deleted    bool      `json:"deleted,omitempty"`
	Redacted   bool      `json:"redacted,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
	ReceivedAt time.Time `json:"received_at"`
	// Body is the record as posted. It is an empty object once the owner has
	// deleted it.
	Body json.RawMessage `json:"body"`
}

// Entity is a project or a workstream.
type Entity struct {
	ID          string    `json:"id"`
	Source      string    `json:"source"`
	Kind        string    `json:"kind"`
	Parent      string    `json:"parent,omitempty"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	State       string    `json:"state,omitempty"`
	Status      string    `json:"status,omitempty"`
	URL         string    `json:"url,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
	Documents   int       `json:"documents"`
	Decisions   int       `json:"decisions"`
}

// The two statuses of a decision.
const (
	DecisionCurrent    = "current"
	DecisionSuperseded = "superseded"
)

// Decision is one recorded decision: who decided what, which agent posted
// it, and what it replaces.
type Decision struct {
	ID              string   `json:"id"`
	Source          string   `json:"source"`
	Project         string   `json:"project"`
	Workstream      string   `json:"workstream,omitempty"`
	Entity          string   `json:"entity"`
	Document        string   `json:"document"`
	Context         string   `json:"context,omitempty"`
	Outcome         string   `json:"outcome"`
	Rationale       string   `json:"rationale,omitempty"`
	RejectedOptions []string `json:"rejected_options,omitempty"`
	Decider         string   `json:"decider"`
	Poster          string   `json:"poster"`
	Author          string   `json:"author,omitempty"`
	Question        string   `json:"question,omitempty"`
	PullRequest     string   `json:"pull_request,omitempty"`
	SpecDocument    string   `json:"spec_document,omitempty"`
	// Supersedes is the decision this one replaces and SupersededBy the one
	// that replaces it. Status is superseded exactly when SupersededBy is set.
	Supersedes   string    `json:"supersedes,omitempty"`
	SupersededBy string    `json:"superseded_by,omitempty"`
	Status       string    `json:"status"`
	DecidedAt    time.Time `json:"decided_at"`
	// Inherited marks a project's decision served on one of its workstreams.
	Inherited bool `json:"inherited,omitempty"`
}

// Bundle is the context Hearsay holds for a scope: its entities, the
// decisions that stand, the latest documents and the questions left open.
// Every line names a document a caller can follow with get_l1.
type Bundle struct {
	Scope         BundleScope `json:"scope"`
	Decisions     []Decision  `json:"decisions"`
	Recent        []Item      `json:"recent"`
	OpenQuestions []Question  `json:"open_questions"`
	Handles       []string    `json:"handles"`
}

// BundleScope is what a bundle is about.
type BundleScope struct {
	ID       string   `json:"id"`
	Entities []Entity `json:"entities"`
}

// Item is one document in a listing: its id and one line about it.
type Item struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Entity    string    `json:"entity"`
	Title     string    `json:"title"`
	Line      string    `json:"line"`
	UpdatedAt time.Time `json:"updated_at"`
	Pending   bool      `json:"pending,omitempty"`
	Model     string    `json:"model,omitempty"`
}

// Question is one open question and the document that raised it.
type Question struct {
	Line     string `json:"line"`
	Document string `json:"document"`
}

// SearchResult is the documents a search matched, best first. Truncated
// reports that more matched than were returned.
type SearchResult struct {
	Documents []Hit `json:"documents"`
	Truncated bool  `json:"truncated"`
}

// Hit is one search match.
type Hit struct {
	Item
	Score float64 `json:"score"`
}

// History is the chain of decisions one decision belongs to, oldest first.
type History struct {
	Decisions []Decision `json:"decisions"`
}

// SourceStatus is one source as the owner sees it.
type SourceStatus struct {
	Name         string     `json:"name"`
	Kind         string     `json:"kind"`
	Records      int        `json:"records"`
	Documents    int        `json:"documents"`
	Decisions    int        `json:"decisions"`
	LastActivity *time.Time `json:"last_activity,omitempty"`
	// Pending is the documents waiting for a model and Failed those whose
	// distillation gave up.
	Pending int `json:"pending"`
	Failed  int `json:"failed"`
}

// Status is the service as the owner sees it.
type Status struct {
	Version string         `json:"version"`
	Sources []SourceStatus `json:"sources"`
	Distill DistillStatus  `json:"distill"`
	Failed  []FailedJob    `json:"failed"`
}

// DistillStatus is the configured model and the queue in front of it.
type DistillStatus struct {
	Model         string     `json:"model"`
	Endpoint      string     `json:"endpoint"`
	ContextTokens int        `json:"context_tokens"`
	Pending       int        `json:"pending"`
	Failed        int        `json:"failed"`
	OldestPending *time.Time `json:"oldest_pending,omitempty"`
}

// FailedJob is a document whose distillation gave up, and why.
type FailedJob struct {
	Document string `json:"document"`
	Attempts int    `json:"attempts"`
	Reason   string `json:"reason"`
}

// PostResult is the answer to a stored record.
type PostResult struct {
	// Record is the id of the L0 record written, and Document the id of the
	// L1 document it is read through.
	Record   string `json:"record"`
	Document string `json:"document,omitempty"`
	// Stored is false when Hearsay already held exactly this record.
	Stored bool `json:"stored"`
}

// Deleted is the answer to an owner's deletion.
type Deleted struct {
	Source   string `json:"source"`
	Artifact string `json:"artifact"`
	Records  int    `json:"records"`
}

// Redistilled is the answer to a redistill request.
type Redistilled struct {
	Documents int `json:"documents"`
}
