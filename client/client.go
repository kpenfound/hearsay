// Package client is how a program talks to Hearsay: the records an agent
// posts, the calls it reads with, and the types both carry. It depends on
// the standard library alone.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// The names of the calls, served at POST /v1/<name>.
const (
	CallGetBundle       = "get_bundle"
	CallSearch          = "search"
	CallDecisionHistory = "decision_history"
	CallGetL1           = "get_l1"
	CallGetL0           = "get_l0"
	CallListSources     = "list_sources"
	CallListEntities    = "list_entities"
	CallListDocuments   = "list_documents"
	CallListDecisions   = "list_decisions"
	CallStatus          = "status"
	CallDelete          = "delete"
	CallRedistill       = "redistill"
)

// The headers a caller sets beside its bearer token.
const (
	// HeaderAs lets the owner read as one of the agents would.
	HeaderAs = "Hearsay-As"
	// HeaderClient names the program calling, for telemetry.
	HeaderClient = "Hearsay-Client"
	// HeaderTrace is the W3C trace header. Hearsay records its spans under
	// the span it names.
	HeaderTrace = "traceparent"
)

// The codes of a refusal.
const (
	CodeInvalid      = "invalid_request"
	CodeUnauthorized = "unauthorized"
	CodeForbidden    = "forbidden"
	CodeNotFound     = "not_found"
	CodeConflict     = "conflict"
	CodeTooLarge     = "too_large"
	CodeInternal     = "internal"
)

// Error is a request Hearsay refused: the HTTP status, a stable code and a
// sentence. The message never holds a record's text.
type Error struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"error"`
}

func (e *Error) Error() string { return fmt.Sprintf("hearsay: %s (%s)", e.Message, e.Code) }

// Call describes one call, as GET /v1/calls lists it.
type Call struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	OwnerOnly   bool   `json:"owner_only,omitempty"`
}

// Client calls one Hearsay as one caller.
type Client struct {
	// URL is the service's base, such as https://hearsay.example.ts.net.
	URL string
	// Token is the caller's own bearer token.
	Token string
	// As, set by the owner, reads as that agent would.
	As string
	// Name is sent as Hearsay-Client.
	Name string
	// Traceparent, when set, returns the W3C traceparent of the work a call
	// is made for, so Hearsay's span joins that trace.
	Traceparent func(context.Context) string
	// HTTP is the client used. Nil is a client with a 30 second timeout.
	HTTP *http.Client
}

var defaultHTTP = &http.Client{Timeout: 30 * time.Second}

func (c *Client) do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	if c.URL == "" {
		return 0, nil, errors.New("hearsay: no URL is configured")
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, fmt.Errorf("hearsay: building the request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.As != "" {
		req.Header.Set(HeaderAs, c.As)
	}
	if c.Name != "" {
		req.Header.Set(HeaderClient, c.Name)
	}
	if c.Traceparent != nil {
		if tp := c.Traceparent(ctx); tp != "" {
			req.Header.Set(HeaderTrace, tp)
		}
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = defaultHTTP
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return 0, nil, fmt.Errorf("hearsay: %s is unreachable: %w", req.URL.Host, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("hearsay: reading the answer: %w", err)
	}
	if resp.StatusCode >= 300 {
		refusal := &Error{Status: resp.StatusCode}
		if json.Unmarshal(raw, refusal) != nil || refusal.Message == "" {
			refusal.Code, refusal.Message = CodeInternal, fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		return resp.StatusCode, nil, refusal
	}
	return resp.StatusCode, raw, nil
}

// Raw makes one call and returns Hearsay's JSON as it was served.
func (c *Client) Raw(ctx context.Context, name string, args any) (json.RawMessage, error) {
	body, err := json.Marshal(args)
	if err != nil {
		return nil, fmt.Errorf("hearsay: encoding the arguments of %s: %w", name, err)
	}
	_, raw, err := c.do(ctx, http.MethodPost, "/v1/"+url.PathEscape(name), body)
	return raw, err
}

func call[T any](ctx context.Context, c *Client, name string, args any) (T, error) {
	var out T
	raw, err := c.Raw(ctx, name, args)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("hearsay: decoding the answer of %s: %w", name, err)
	}
	return out, nil
}

// Post sends one record to a source. Stored is false in the result when
// Hearsay already held exactly that record, or had nothing to delete.
func (c *Client) Post(ctx context.Context, source string, rec Record) (PostResult, error) {
	if err := rec.Validate(); err != nil {
		return PostResult{}, err
	}
	body, err := json.Marshal(rec)
	if err != nil {
		return PostResult{}, fmt.Errorf("hearsay: encoding the record: %w", err)
	}
	if len(body) > MaxRecordBytes {
		return PostResult{}, &Error{Status: http.StatusRequestEntityTooLarge, Code: CodeTooLarge, Message: "the record is over the 4 MiB limit"}
	}
	status, raw, err := c.do(ctx, http.MethodPost, "/hooks/"+url.PathEscape(source), body)
	if err != nil || status == http.StatusNoContent {
		return PostResult{}, err
	}
	var out PostResult
	if err := json.Unmarshal(raw, &out); err != nil {
		return PostResult{}, fmt.Errorf("hearsay: decoding the answer of the post: %w", err)
	}
	return out, nil
}

// Calls lists the calls the service offers this caller.
func (c *Client) Calls(ctx context.Context) ([]Call, error) {
	_, raw, err := c.do(ctx, http.MethodGet, "/v1/calls", nil)
	if err != nil {
		return nil, err
	}
	var out struct {
		Calls []Call `json:"calls"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("hearsay: decoding the call list: %w", err)
	}
	return out.Calls, nil
}

// ScopeArgs names what a read is about: a source, or the entity id of a
// project or workstream.
type ScopeArgs struct {
	Scope string `json:"scope,omitempty"`
}

// Bundle reads the context bundle of a scope.
func (c *Client) Bundle(ctx context.Context, scope string) (Bundle, error) {
	return call[Bundle](ctx, c, CallGetBundle, ScopeArgs{Scope: scope})
}

// SearchArgs is a full-text search. Scope, Limit and the window are
// optional: a document is in the window when it was created before Until
// and last active at or after Since.
type SearchArgs struct {
	Query string     `json:"query"`
	Scope string     `json:"scope,omitempty"`
	Limit int        `json:"limit,omitempty"`
	Since *time.Time `json:"since,omitempty"`
	Until *time.Time `json:"until,omitempty"`
}

// Search finds documents.
func (c *Client) Search(ctx context.Context, args SearchArgs) (SearchResult, error) {
	return call[SearchResult](ctx, c, CallSearch, args)
}

// IDArgs names one document or record.
type IDArgs struct {
	ID string `json:"id"`
}

// DecisionHistory reads the chain of decisions the decision document id
// belongs to, oldest first.
func (c *Client) DecisionHistory(ctx context.Context, id string) (History, error) {
	return call[History](ctx, c, CallDecisionHistory, IDArgs{ID: id})
}

// Document reads one L1 document with its text.
func (c *Client) Document(ctx context.Context, id string) (Document, error) {
	return call[Document](ctx, c, CallGetL1, IDArgs{ID: id})
}

// Record reads one L0 record.
func (c *Client) Record(ctx context.Context, id string) (StoredRecord, error) {
	return call[StoredRecord](ctx, c, CallGetL0, IDArgs{ID: id})
}

// Sources lists the sources the caller may read.
func (c *Client) Sources(ctx context.Context) ([]SourceStatus, error) {
	out, err := call[struct {
		Sources []SourceStatus `json:"sources"`
	}](ctx, c, CallListSources, struct{}{})
	return out.Sources, err
}

// Entities lists the projects and workstreams within a scope.
func (c *Client) Entities(ctx context.Context, scope string) ([]Entity, error) {
	out, err := call[struct {
		Entities []Entity `json:"entities"`
	}](ctx, c, CallListEntities, ScopeArgs{Scope: scope})
	return out.Entities, err
}

// ListArgs selects documents or decisions: within Scope, and for documents
// of one Kind or distilled by one Model.
type ListArgs struct {
	Scope string `json:"scope,omitempty"`
	Kind  string `json:"kind,omitempty"`
	Model string `json:"model,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

// Listing is a page of documents. Truncated reports that more matched.
type Listing struct {
	Documents []Item `json:"documents"`
	Truncated bool   `json:"truncated"`
}

// Documents lists documents, most recently active first.
func (c *Client) Documents(ctx context.Context, args ListArgs) (Listing, error) {
	return call[Listing](ctx, c, CallListDocuments, args)
}

// Decisions lists the decisions within a scope in full, newest first.
func (c *Client) Decisions(ctx context.Context, args ListArgs) ([]Decision, error) {
	out, err := call[struct {
		Decisions []Decision `json:"decisions"`
	}](ctx, c, CallListDecisions, args)
	return out.Decisions, err
}

// Status reads the service's status. Only the owner may.
func (c *Client) Status(ctx context.Context) (Status, error) {
	return call[Status](ctx, c, CallStatus, struct{}{})
}

// Delete removes one artifact, named by a document or record id, and
// everything derived from it. Only the owner may.
func (c *Client) Delete(ctx context.Context, id string) (Deleted, error) {
	return call[Deleted](ctx, c, CallDelete, IDArgs{ID: id})
}

// RedistillArgs selects the documents to distill again: those a model or a
// prompt version produced. Empty selects every distilled document.
type RedistillArgs struct {
	Model         string `json:"model,omitempty"`
	PromptVersion string `json:"prompt_version,omitempty"`
}

// Redistill queues documents to be distilled again. Only the owner may.
func (c *Client) Redistill(ctx context.Context, args RedistillArgs) (Redistilled, error) {
	return call[Redistilled](ctx, c, CallRedistill, args)
}
