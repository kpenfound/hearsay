package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// The kinds of record a source accepts.
const (
	KindProject    = "project"
	KindWorkstream = "workstream"
	KindUpdate     = "update"
	KindDocument   = "document"
	KindDecision   = "decision"
)

// The states a project or workstream may state.
const (
	StateProposed  = "proposed"
	StateStarted   = "started"
	StateBlocked   = "blocked"
	StateCompleted = "completed"
	StateAbandoned = "abandoned"
)

// MaxRecordBytes is the largest record body a source accepts.
const MaxRecordBytes = 4 << 20

const (
	maxIDLen           = 128
	maxNameLen         = 512
	maxStatusLen       = 64
	maxAttributionLen  = 128
	maxRejectedOptions = 32
	maxQuestionLen     = 256
	maxLinkLen         = 2048
)

// ErrInvalid is wrapped by every error [Record.Validate] and [ParseRecord]
// return, so a caller can tell a refused record from a failure to send one.
var ErrInvalid = errors.New("invalid record")

// Record is one record as an agent posts it to POST /hooks/<source>, or the
// deletion of one. Each kind takes only its own fields: a field that belongs
// to another kind is refused, not ignored.
//
// A project is named by Project, a workstream by Project and Workstream, and
// an update, document or decision by its own id within a project and,
// optionally, a workstream. Posting a record again with the same ids revises
// it. A deletion carries the ids and Deleted alone.
type Record struct {
	Kind       string `json:"kind"`
	Project    string `json:"project"`
	Workstream string `json:"workstream,omitempty"`

	// Name and Description describe a project or workstream. A document has a
	// Name and a Body.
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
	// State is one of the five core states and Status the source's own word
	// for it. Only a project or workstream has them.
	State  string `json:"state,omitempty"`
	Status string `json:"status,omitempty"`

	// Update is an update's id and Text what it says.
	Update string `json:"update,omitempty"`
	Text   string `json:"text,omitempty"`

	// Document is a document's id and Body its markdown.
	Document string `json:"document,omitempty"`
	Body     string `json:"body,omitempty"`

	// Decision is a decision's id. Outcome and Decider are required. Supersedes
	// names the decision of the same project this one replaces, and Question
	// is a stable key for the question it answers.
	Decision        string   `json:"decision,omitempty"`
	Context         string   `json:"context,omitempty"`
	Outcome         string   `json:"outcome,omitempty"`
	Rationale       string   `json:"rationale,omitempty"`
	RejectedOptions []string `json:"rejected_options,omitempty"`
	Decider         string   `json:"decider,omitempty"`
	Supersedes      string   `json:"supersedes,omitempty"`
	SpecDocument    string   `json:"spec_document,omitempty"`
	PullRequest     string   `json:"pull_request,omitempty"`
	Question        string   `json:"question,omitempty"`

	// URL links to the record where it lives, and Author is who the poster
	// says wrote it.
	URL    string `json:"url,omitempty"`
	Author string `json:"author,omitempty"`

	CreatedAt time.Time `json:"created_at,omitzero"`
	UpdatedAt time.Time `json:"updated_at,omitzero"`
	Deleted   bool      `json:"deleted,omitempty"`
}

var kindFields = map[string][]string{
	KindProject:    {"kind", "project", "name", "description", "state", "status", "url", "author", "created_at", "updated_at", "deleted"},
	KindWorkstream: {"kind", "project", "workstream", "name", "description", "state", "status", "url", "author", "created_at", "updated_at", "deleted"},
	KindUpdate:     {"kind", "project", "workstream", "update", "text", "url", "author", "created_at", "updated_at", "deleted"},
	KindDocument:   {"kind", "project", "workstream", "document", "name", "body", "url", "author", "created_at", "updated_at", "deleted"},
	KindDecision: {"kind", "project", "workstream", "decision", "context", "outcome", "rationale", "rejected_options", "decider",
		"supersedes", "spec_document", "pull_request", "question", "author", "created_at", "updated_at", "deleted"},
}

var deletionFields = []string{"kind", "project", "workstream", "update", "document", "decision", "deleted"}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// ParseRecord decodes and validates one posted record. It refuses unknown
// fields, null values, and fields that do not belong on the record's kind.
func ParseRecord(raw []byte) (Record, error) {
	var present map[string]json.RawMessage
	if err := json.Unmarshal(raw, &present); err != nil {
		return Record{}, invalid("the body is not a JSON object")
	}
	for name, value := range present {
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return Record{}, invalid("%s must not be null", name)
		}
	}
	var r Record
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return Record{}, invalid("%s", strings.TrimPrefix(err.Error(), "json: "))
	}
	allowed, ok := kindFields[r.Kind]
	if !ok {
		return Record{}, invalid("kind must be project, workstream, update, document or decision")
	}
	if r.Deleted {
		allowed = deletionFields
	}
	for name := range present {
		if !contains(allowed, name) {
			if r.Deleted {
				return Record{}, invalid("a deletion carries only ids and deleted: true")
			}
			return Record{}, invalid("%s does not belong on a %s", name, r.Kind)
		}
	}
	if err := r.Validate(); err != nil {
		return Record{}, err
	}
	return r, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// ValidID reports whether s is an id: 1 to 128 bytes of letters, digits,
// `-`, `_`, `.` and `/`.
func ValidID(s string) bool {
	if len(s) == 0 || len(s) > maxIDLen {
		return false
	}
	for i := range len(s) {
		b := s[i]
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		case b == '-', b == '_', b == '.', b == '/':
		default:
			return false
		}
	}
	return true
}

// Artifact is the record's identity within its source: the project, then the
// workstream if it has one, then the record's kind and id.
func (r Record) Artifact() (string, error) {
	if !ValidID(r.Project) {
		return "", invalid("project must be 1 to 128 bytes of letters, digits, -, _, . and /")
	}
	artifact := r.Project
	if r.Workstream != "" {
		if !ValidID(r.Workstream) {
			return "", invalid("workstream must be 1 to 128 bytes of letters, digits, -, _, . and /")
		}
		if r.Kind == KindProject {
			return "", invalid("a project has no workstream")
		}
		artifact += "#" + r.Workstream
	}
	var id string
	switch r.Kind {
	case KindProject:
		return artifact, nil
	case KindWorkstream:
		if r.Workstream == "" {
			return "", invalid("a workstream needs a workstream id")
		}
		return artifact, nil
	case KindUpdate:
		id = r.Update
	case KindDocument:
		id = r.Document
	case KindDecision:
		id = r.Decision
	default:
		return "", invalid("kind must be project, workstream, update, document or decision")
	}
	if !ValidID(id) {
		return "", invalid("a %s needs a valid %s id", r.Kind, r.Kind)
	}
	return artifact + ":" + r.Kind + ":" + id, nil
}

// Entity is the id of the project or workstream the record is, or is about:
// `work:<source>:<project>` or `work:<source>:<project>#<workstream>`.
func (r Record) Entity(source string) string {
	return EntityID(source, r.Project, r.Workstream)
}

// EntityID builds the id of a project's entity, or of one of its workstreams.
func EntityID(source, project, workstream string) string {
	id := "work:" + source + ":" + project
	if workstream != "" {
		id += "#" + workstream
	}
	return id
}

// Validate reports why the record would be refused, or nil.
func (r Record) Validate() error {
	if _, err := r.Artifact(); err != nil {
		return err
	}
	if r.Deleted {
		return nil
	}
	if r.CreatedAt.IsZero() {
		return invalid("created_at is required, as RFC 3339")
	}
	if !r.UpdatedAt.IsZero() && r.UpdatedAt.Before(r.CreatedAt) {
		return invalid("updated_at must not be earlier than created_at")
	}
	if r.URL != "" && !webURL(r.URL) {
		return invalid("url must be an absolute http or https URL of at most %d bytes", maxLinkLen)
	}
	if !attribution(r.Author, true) {
		return invalid("author must be at most %d bytes with no control characters", maxAttributionLen)
	}
	switch r.Kind {
	case KindProject, KindWorkstream:
		return r.validateEntity()
	case KindUpdate:
		if blank(r.Text) {
			return invalid("text is required on an update")
		}
	case KindDocument:
		if blank(r.Name) || len(r.Name) > maxNameLen {
			return invalid("name is required on a document, at most %d bytes", maxNameLen)
		}
		if blank(r.Body) {
			return invalid("body is required on a document")
		}
	case KindDecision:
		return r.validateDecision()
	}
	return nil
}

func (r Record) validateEntity() error {
	if blank(r.Name) || len(r.Name) > maxNameLen {
		return invalid("name is required on a %s, at most %d bytes", r.Kind, maxNameLen)
	}
	switch r.State {
	case "":
		if r.Status != "" {
			return invalid("status requires state")
		}
	case StateProposed, StateStarted, StateBlocked, StateCompleted, StateAbandoned:
	default:
		return invalid("state must be proposed, started, blocked, completed or abandoned")
	}
	if len(r.Status) > maxStatusLen {
		return invalid("status must be at most %d bytes", maxStatusLen)
	}
	return nil
}

func (r Record) validateDecision() error {
	if blank(r.Outcome) {
		return invalid("outcome is required on a decision")
	}
	if blank(r.Decider) || !attribution(r.Decider, false) {
		return invalid("decider is required on a decision: who decided it, in at most %d bytes", maxAttributionLen)
	}
	if len(r.RejectedOptions) > maxRejectedOptions {
		return invalid("rejected_options has at most %d entries", maxRejectedOptions)
	}
	for _, option := range r.RejectedOptions {
		if blank(option) {
			return invalid("rejected_options entries must not be empty")
		}
	}
	if r.Supersedes != "" {
		if !ValidID(r.Supersedes) {
			return invalid("supersedes must be a decision id")
		}
		if r.Supersedes == r.Decision {
			return invalid("a decision cannot supersede itself")
		}
	}
	if r.SpecDocument != "" && !ValidID(r.SpecDocument) {
		return invalid("spec_document must be a document id")
	}
	if r.PullRequest != "" && !webURL(r.PullRequest) {
		return invalid("pull_request must be an absolute http or https URL of at most %d bytes", maxLinkLen)
	}
	if r.Question != "" && !validQuestion(r.Question) {
		return invalid("question must be 1 to %d bytes with no whitespace or control characters", maxQuestionLen)
	}
	return nil
}

func blank(s string) bool { return strings.TrimSpace(s) == "" }

func attribution(s string, optional bool) bool {
	if s == "" {
		return optional
	}
	return len(s) <= maxAttributionLen && utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

func webURL(s string) bool {
	if s == "" || len(s) > maxLinkLen || !utf8.ValidString(s) || strings.ContainsFunc(s, unicode.IsControl) {
		return false
	}
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func validQuestion(s string) bool {
	return len(s) <= maxQuestionLen && utf8.ValidString(s) &&
		!strings.ContainsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}
