package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/bundle"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/agent"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/l2"
	"github.com/kpenfound/hearsay/internal/l3"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// AuditSource is the source id the audit and assertion events this service
// writes carry. It is Hearsay itself rather than a connector
// (docs/connector-contract.md), so no ingest allowlist names it and no
// connector may emit under it.
const AuditSource = connector.SelfSource

// Caller is the authenticated person a request is for and, if present, the
// authenticated agent acting with that person's delegated credential.
type Caller struct {
	Principal string
	Agent     string
	Session   string
	// SessionSource is resolved from the authenticated session artifact.
	SessionSource string
}

// The headers a caller is named by. Names alone grant no access.
const (
	PrincipalHeader = "Hearsay-Principal"
	AgentHeader     = "Hearsay-Agent"
	SessionHeader   = "Hearsay-Session"
)

// Error is a call that did not succeed, with the HTTP status it is served as and
// a message that is a fixed sentence or names only what the caller sent: it
// never carries an error from Postgres, a model or a source.
//
// Code is a stable machine-readable reason beside the message. Only a call that
// documents its refusals sets one (`decide`, `delete`, `coverage` and a refused
// `search` window); the failures every call shares, and every other call's,
// have none and are served without a `code` field.
type Error struct {
	Status  int
	Message string
	Code    string
}

func (e *Error) Error() string { return e.Message }

func fail(status int, format string, args ...any) *Error {
	return &Error{Status: status, Message: fmt.Sprintf(format, args...)}
}

var errInternal = &Error{Status: http.StatusInternalServerError, Message: "the call failed; the server log says why"}

// ErrorBody is how an [Error] is encoded, on every interface.
func ErrorBody(e *Error) []byte {
	body, _ := json.Marshal(struct {
		Error string `json:"error"`
		Code  string `json:"code,omitempty"`
	}{e.Message, e.Code})
	return body
}

// Tool describes one call, for MCP's tools/list. The same list is what the
// HTTP surface serves, so the two cannot offer different calls.
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

// Calls is the API, independent of the interface that serves it: a call
// takes a caller, a name and JSON arguments, and returns the bytes every
// interface serves verbatim. That is what makes the same request over MCP and
// HTTP byte-identical — there is one encoding, and it happens here.
type Calls struct {
	security       *authorization.Authority
	db             DB
	docs           *l1.Store
	events         *l0.Store
	graph          *l2.Store
	pool           *pgxpool.Pool
	repo           config.Repo
	authority      config.Authority
	assembler      *bundle.Assembler
	cache          *readCache
	watches        *watchCache
	resolver       *principal.Resolver
	auth           *authenticator
	embedder       l1.Embedder
	sessionSources []string
	watchWait      time.Duration
	stopping       chan struct{}
	stopOnce       sync.Once
}

// DB is what the call layer runs on: a pool, in whose transactions `assert`
// writes its event and the job that appends its stance together.
type DB interface {
	l2.Querier
	Begin(ctx context.Context) (pgx.Tx, error)
}

// NewCalls builds the call layer over a database and a configuration. A nil
// embedder is a deployment with no `embed` tier, whose search is full text
// alone.
func NewCalls(q DB, repo config.Repo, embedder l1.Embedder) (*Calls, error) {
	auth, err := newAuthenticator(repo.Principals)
	if err != nil {
		return nil, fmt.Errorf("configuring API authentication: %w", err)
	}
	resolver, err := repo.Resolver()
	if err != nil {
		return nil, fmt.Errorf("building the identity resolver: %w", err)
	}
	var sessionSources []string
	for _, source := range repo.Sources {
		if source.Type == agent.Type {
			sessionSources = append(sessionSources, source.ID)
		}
	}
	graph := l2.New(q)
	pool, _ := q.(*pgxpool.Pool)
	return &Calls{
		db:             q,
		pool:           pool,
		repo:           repo,
		docs:           l1.New(q),
		events:         l0.New(q),
		graph:          graph,
		assembler:      bundle.New(q).WithDirectiveSources(repo, resolver).WithAuthority(repo.Authority),
		cache:          newReadCache(),
		watches:        newWatchCache(),
		authority:      repo.Authority,
		resolver:       resolver,
		auth:           auth,
		embedder:       embedder,
		sessionSources: sessionSources,
		watchWait:      DefaultWatchWait,
		stopping:       make(chan struct{}),
	}, nil
}

// WithBudget sets the bundle budget, in estimated tokens.
func (c *Calls) WithBudget(tokens int) {
	c.assembler = c.assembler.WithBudget(tokens)
	c.cache = newReadCache()
}

type call struct {
	tool Tool
	run  func(ctx context.Context, c *Calls, caller Caller, reader l1.Reader, args json.RawMessage) (any, error)
}

var calls = []call{
	{Tool{"get_bundle", "The context bundle for a scope, with an optional directive from a triggering L0 message id; its other sections contain entities, current stances, recent activity, open questions and up to three conflicts. Each conflict carries a topic_id, current position, tier and stakes.",
		schema(`{"scope":{"type":"string","description":"the entity id the bundle is for, such as tracker:github:acme/api#12"},"directive":{"type":"string","description":"L0 event id of the triggering message"}}`, "scope")}, getBundle},
	{Tool{"resolve", "The entity ids a piece of text names, by alias and by path.",
		schema(`{"text":{"type":"string"}}`, "text")}, resolve},
	{Tool{"stance_history", "Every stance on a topic the caller may read, oldest first, with the topic's current stance and its tier: ratified, inferred or contested. A topic merged into another answers as that one, and the merges and splits that shaped it are listed.",
		schema(`{"topic":{"type":"string","description":"a topic id, from a bundle's topic_id"}}`, "topic")}, stanceHistory},
	{Tool{"get_l1", "One L1 document by id.",
		schema(`{"id":{"type":"string"}}`, "id")}, getL1},
	{Tool{"get_l0", "One L0 event by id.",
		schema(`{"id":{"type":"string"}}`, "id")}, getL0},
	{Tool{"get_session", "Follow an assertion event id to the agent session and its ordered events, bundle audits and handle audits.",
		schema(`{"assertion":{"type":"string"}}`, "assertion")}, getSession},
	{Tool{"search", "Hybrid retrieval over L1: full text over each document's own words and its distilled summary and outcome, and embeddings where an embed tier exists, fused by rank. Optional since and until (RFC 3339) keep documents created before until and last active at or after since; a malformed or inverted window is refused. Returns documents, not answers, and truncated: true when more documents matched than were returned or a half reached its candidate cutoff.",
		schema(`{"query":{"type":"string"},"scope":{"type":"string","description":"an entity id to search within"},"limit":{"type":"integer"},"since":{"type":"string","description":"RFC 3339: only documents last active at or after this time"},"until":{"type":"string","description":"RFC 3339: only documents created before this time"}}`, "query")}, search},
	{Tool{"traverse", "Traverse typed graph edges, returning ids plus one line per node. Follows the topic ledger and is access-filtered at every hop. Continue with get_bundle for an entity briefing, stance_history for a topic's positions and provenance, or get_l1 for a document. Principals are terminal; L0 is excluded.",
		schema(`{"start":{"type":"array","minItems":1,"maxItems":10,"items":{"type":"object","properties":{"type":{"type":"string","enum":["entity","topic","stance","document"]},"id":{"type":"string"}},"required":["type","id"],"additionalProperties":false}},"steps":{"type":"array","minItems":1,"maxItems":4,"items":{"type":"object","properties":{"edge":{"type":"string","enum":["part_of","has_part","topics","about","documents","scope","anchors","owners","stances","topic","evidence","cited_by","supersedes","superseded_by","author","participants"]},"depth":{"type":"string","description":"n or m..n, default 1; at most 6 on part_of, has_part, supersedes, superseded_by"},"where":{"type":"object","description":"Target filters: entity type/state; document kind/class/state/since; topic tier/since; stance current/since. since is RFC3339; current is boolean; other values are strings."}},"required":["edge"],"additionalProperties":false}},"limit":{"type":"integer","minimum":1,"maximum":200,"default":50}}`, "start", "steps")}, traverse},
	{Tool{"watch", "Long-poll for new events on a scope: the L0 events after the cursor whose L1 documents are about the scope or an entity under it, oldest first, from the latest completed processing window. Notifications wait for successful distillation and generation publication; a delayed or failed window can increase their age. A notification is an event id, kind, source, time and document id, and no content. With none to return it waits up to 25 seconds and returns an empty list. Pass the returned cursor as after next time; omit after to start from now. Restart or evicted history uses authoritative catch-up through the completed feed boundary. An agent needs class orchestrator or above.",
		schema(`{"scope":{"type":"string","description":"the entity id to watch"},"filter":{"type":"object","properties":{"kinds":{"type":"array","items":{"type":"string"}},"sources":{"type":"array","items":{"type":"string"}}},"additionalProperties":false,"description":"only these event kinds and sources; an empty list is every one"},"after":{"type":"string","description":"the cursor the previous watch returned"}}`, "scope")}, watch},
	{Tool{"assert", "Propose a position on an existing topic, citing the L1 documents it rests on. Only an agent of class worker or above may; the stance is appended by the assertion worker, ranks as class agent and does not ratify on its own under the default authority policy. Returns the id of the L0 assertion event; repeating a request returns the same id and writes nothing more.",
		schema(`{"topic":{"type":"string","description":"an existing topic id, from a bundle's topic_id"},"position":{"type":"string","description":"the position, at most 2000 bytes"},"evidence":{"type":"array","items":{"type":"string"},"minItems":1,"maxItems":32,"description":"L1 document ids the position rests on; the caller must be able to read every one"}}`, "topic", "position", "evidence")}, assertStance},
	{decideTool, decide},
	{coverageTool, coverage},
	{deleteTool, deleteEvents},
}

func schema(properties string, required ...string) json.RawMessage {
	req, _ := json.Marshal(required)
	return json.RawMessage(`{"type":"object","properties":` + properties + `,"required":` + string(req) + `,"additionalProperties":false}`)
}

// Tools is every call, for an interface to list.
func Tools() []Tool {
	out := make([]Tool, len(calls))
	for i, c := range calls {
		out[i] = c.tool
	}
	return out
}

// Call runs one call for a caller and returns what every interface serves. A
// failure is always an [*Error]. Protected calls require WithAuthorization.
func (c *Calls) Call(ctx context.Context, caller Caller, name string, args json.RawMessage) ([]byte, error) {
	i := slices.IndexFunc(calls, func(k call) bool { return k.tool.Name == name })
	if i < 0 {
		return nil, fail(http.StatusNotFound, "no such call %q", name)
	}
	if c.security == nil {
		return nil, errAuthority
	}
	var stamp authorization.Stamp
	if c.security != nil && name != "delete" {
		var err error
		stamp, err = c.security.Snapshot(ctx)
		if err != nil {
			return nil, errAuthority
		}
	}
	if name == "delete" {
		var err error
		stamp, err = c.security.DeletionStamp(ctx)
		if err != nil {
			return nil, errAuthority
		}
		if caller.Session != "" {
			if _, err := c.security.Snapshot(ctx); err != nil {
				return nil, errAuthority
			}
		}
	}
	marker, ok := ctx.Value(responseKey{}).(*responseStamp)
	if !ok {
		marker = &responseStamp{}
		ctx = context.WithValue(ctx, responseKey{}, marker)
	}
	marker.stamp = stamp
	if name == "watch" {
		return c.callWatch(ctx, caller, args, stamp)
	}
	evaluation, refreshing := ctx.Value(readEvaluationKey{}).(*readEvaluation)
	if !refreshing {
		evaluation = &readEvaluation{}
		ctx = context.WithValue(ctx, readEvaluationKey{}, evaluation)
	}
	c.cache.mu.Lock()
	reusable := c.cache.enabled && !refreshing && (name == "get_bundle" || isHandleCall(name))
	c.cache.mu.Unlock()
	var request readRequest
	var key string
	var generation readVersion
	if reusable {
		var body []byte
		var err error
		request, key, generation, body, err = c.reusableRead(ctx, caller, name, args, stamp)
		if err != nil || body != nil {
			return body, err
		}
		evaluation.deferAudit = true
	}
	reader, err := c.readerFor(ctx, caller)
	if errors.Is(context.Cause(ctx), authorization.ErrUnsafe) {
		return nil, errAuthority
	}
	if err != nil {
		var e *Error
		if errors.As(err, &e) {
			return nil, e
		}
		telemetry.Logger(ctx).ErrorContext(ctx, "composing a reach failed", "call", name, "principal", caller.Principal, "agent", caller.Agent, "error", err)
		return nil, errInternal
	}
	caller.SessionSource = ""
	if caller.Session != "" {
		caller.SessionSource, err = c.sessionSource(ctx, caller, reader, caller.Session, "")
		if err != nil {
			return nil, err
		}
	}
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage(`{}`)
	}
	result, err := calls[i].run(ctx, c, caller, reader, args)
	if errors.Is(context.Cause(ctx), authorization.ErrUnsafe) {
		return nil, errAuthority
	}
	if caller.Session != "" && isHandleCall(name) {
		if auditErr := c.auditHandle(ctx, caller, reader, name, args, result, err); auditErr != nil {
			return nil, auditRefusal(ctx, name, auditErr)
		}
	}
	if err != nil {
		var e *Error
		if errors.As(err, &e) {
			return nil, e
		}
		telemetry.Logger(ctx).ErrorContext(ctx, "call failed", "call", name, "principal", caller.Principal, "agent", caller.Agent, "error", err)
		return nil, errInternal
	}
	if name == "decide" {
		if err := c.invalidateContent(ctx); err != nil {
			return nil, errInternal
		}
		c.cache.clear(true)
	}
	if name == "delete" {
		current, err := c.security.DeletionStamp(ctx)
		if err != nil || current != marker.stamp {
			return nil, errAuthority
		}
	}
	if c.security != nil && name != "delete" {
		current, err := c.security.Snapshot(ctx)
		if err != nil || current != stamp {
			return nil, errAuthority
		}
		if marker, ok := ctx.Value(responseKey{}).(*responseStamp); ok {
			marker.stamp = stamp
		}
	}
	body, raw := result.([]byte)
	if !raw {
		body, err = json.Marshal(result)
	}
	if err != nil {
		telemetry.Logger(ctx).ErrorContext(ctx, "encoding a result failed", "call", name, "error", err)
		return nil, errInternal
	}
	if reusable {
		served, err := readFreshness(body, generation.publication, true)
		if err != nil {
			return nil, errInternal
		}
		if err := c.commitReadAudit(ctx, caller, evaluation.audit, served); err != nil {
			return nil, auditRefusal(ctx, name, err)
		}
		if err := c.retainRead(ctx, readEntry{key: key, request: request, body: body, audit: evaluation.audit, stamp: stamp, fresh: true}, generation); err != nil {
			return nil, err
		}
		return served, nil
	}
	return body, nil
}

func (c *Calls) readerFor(ctx context.Context, caller Caller) (l1.Reader, error) {
	if caller.Principal == "" {
		return l1.Reader{}, fail(http.StatusUnauthorized, "no principal: name the person the call is for in the %s header", PrincipalHeader)
	}
	human, ok := c.resolver.Principal(caller.Principal)
	if !ok {
		return l1.Reader{}, fail(http.StatusForbidden, "%q is not a configured principal", caller.Principal)
	}
	var eff principal.Effective
	var agentScopes principal.Scopes
	var err error
	if caller.Agent == "" {
		eff, err = principal.HumanRead(human, human.Grant)
	} else {
		agent, found := c.resolver.Principal(caller.Agent)
		if !found {
			return l1.Reader{}, fail(http.StatusForbidden, "%q is not a configured principal", caller.Agent)
		}
		agentScopes = agent.Grant.Scopes
		eff, err = principal.AgentRead(agent, human, agent.Grant, human.Grant)
	}
	if err != nil {
		return l1.Reader{}, fail(http.StatusForbidden, "%s", err.Error())
	}
	if eff, err = principal.Reach(ctx, c.graph, eff, human.Grant.Scopes, agentScopes); err != nil {
		return l1.Reader{}, err
	}
	reader, err := l1.ReaderFor(ctx, c.db, c.resolver, eff)
	if err != nil {
		return l1.Reader{}, err
	}
	return reader, nil
}

func decode(args json.RawMessage, into any) error {
	dec := json.NewDecoder(bytes.NewReader(args))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return fail(http.StatusBadRequest, "the arguments are not what this call takes: %s", err.Error())
	}
	if dec.More() {
		return fail(http.StatusBadRequest, "the arguments are more than one JSON object")
	}
	return nil
}

func required(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fail(http.StatusBadRequest, "%s is required", name)
	}
	return nil
}

func getBundle(ctx context.Context, c *Calls, caller Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args struct {
		Scope     string `json:"scope"`
		Directive string `json:"directive"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("scope", args.Scope); err != nil {
		return nil, err
	}
	b, report, err := c.assembler.AssembleForEvent(ctx, reader, args.Scope, args.Directive)
	if err != nil {
		return nil, err
	}
	body, err := bundle.Encode(b)
	if err != nil {
		return nil, err
	}
	if err := c.audit(ctx, caller, reader, args.Scope, body, report); err != nil {
		return nil, err
	}
	return body, nil
}

// AuditRecord is what an audit event's payload.native holds. Bundle audits
// name the served, trimmed section ids and a digest, never bundle text. Handle
// audits exist only for authenticated sessions; they name successful targets
// or returned ids, and omit both on refusal. Query text and content are never
// stored. Both kinds retain the closed audit ACL.
//
// Class is the agent's class, which capped the reach the bundle was assembled
// within. What that reach left out is Report.Reach, counted apart from what the
// access lists withheld.
type AuditRecord struct {
	Call          string              `json:"call"`
	Principal     string              `json:"principal"`
	Agent         string              `json:"agent,omitempty"`
	Class         string              `json:"class,omitempty"`
	Session       string              `json:"session,omitempty"`
	SessionSource string              `json:"session_source,omitempty"`
	Scope         string              `json:"scope,omitempty"`
	Bundle        string              `json:"bundle,omitempty"`
	Report        bundle.Report       `json:"report,omitempty"`
	Sections      map[string]AuditIDs `json:"sections,omitempty"`
	TargetIDs     []string            `json:"target_ids,omitempty"`
	ReturnedIDs   []string            `json:"returned_ids,omitempty"`
	Status        int                 `json:"status,omitempty"`
}

// AuditIDs contains only ids that a bundle section actually served.
type AuditIDs struct {
	L1       []string `json:"l1,omitempty"`
	Topics   []string `json:"topics,omitempty"`
	Entities []string `json:"entities,omitempty"`
}

func (c *Calls) audit(ctx context.Context, caller Caller, reader l1.Reader, scope string, body []byte, report bundle.Report) error {
	sum := sha256.Sum256(body)
	var served bundle.Bundle
	if err := json.Unmarshal(body, &served); err != nil {
		return fmt.Errorf("decoding the served bundle for audit: %w", err)
	}
	record := AuditRecord{
		Call: "get_bundle", Principal: caller.Principal, Agent: caller.Agent, Class: string(reader.Effective.Class), Session: caller.Session, SessionSource: caller.SessionSource, Scope: scope,
		Bundle: "sha256:" + hex.EncodeToString(sum[:]), Report: report, Sections: bundleSectionIDs(served),
	}
	return c.appendAudit(ctx, caller, record)
}

func bundleSectionIDs(b bundle.Bundle) map[string]AuditIDs {
	sections := map[string]AuditIDs{}
	ids := AuditIDs{}
	for _, e := range b.Scope.Entities {
		ids.Entities = append(ids.Entities, e.ID)
		if e.L1 != "" {
			ids.L1 = append(ids.L1, e.L1)
		}
	}
	sections["scope.entities"] = ids
	ids = AuditIDs{}
	for _, a := range b.Anchors {
		ids.L1 = append(ids.L1, a.L1)
	}
	sections["anchors"] = ids
	ids = AuditIDs{}
	for _, s := range b.Stances {
		ids.Topics = append(ids.Topics, s.TopicID)
		ids.L1 = append(ids.L1, s.Evidence...)
	}
	sections["stances"] = ids
	ids = AuditIDs{}
	for _, item := range b.Recent.Items {
		ids.L1 = append(ids.L1, item.L1)
	}
	sections["recent"] = ids
	ids = AuditIDs{}
	for _, q := range b.OpenQuestions {
		ids.L1 = append(ids.L1, q.Evidence...)
	}
	sections["open_questions"] = ids
	ids = AuditIDs{}
	for _, conflict := range b.Conflicts {
		ids.Topics = append(ids.Topics, conflict.TopicID)
	}
	sections["conflicts"] = ids
	return sections
}

func isHandleCall(name string) bool {
	switch name {
	case "get_l1", "get_l0", "stance_history", "search", "resolve", "traverse":
		return true
	default:
		return false
	}
}

func (c *Calls) auditHandle(ctx context.Context, caller Caller, reader l1.Reader, name string, raw json.RawMessage, result any, callErr error) error {
	record := AuditRecord{Call: name, Principal: caller.Principal, Agent: caller.Agent, Class: string(reader.Effective.Class), Session: caller.Session, SessionSource: caller.SessionSource}
	if callErr != nil {
		var e *Error
		if errors.As(callErr, &e) {
			record.Status = e.Status
		} else {
			record.Status = http.StatusInternalServerError
		}
		return c.appendAudit(ctx, caller, record)
	}
	var args struct {
		ID    string `json:"id"`
		Topic string `json:"topic"`
		Scope string `json:"scope"`
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for key, dest := range map[string]*string{"id": &args.ID, "topic": &args.Topic, "scope": &args.Scope} {
		if value, ok := fields[key]; ok {
			if err := json.Unmarshal(value, dest); err != nil {
				return err
			}
		}
	}
	record.Scope = args.Scope
	switch name {
	case "get_l1", "get_l0":
		record.TargetIDs = []string{args.ID}
	case "stance_history":
		record.TargetIDs = []string{args.Topic}
		record.ReturnedIDs = []string{result.(History).ID}
	case "search":
		for _, hit := range result.(SearchResult).Documents {
			record.ReturnedIDs = append(record.ReturnedIDs, hit.ID)
		}
	case "traverse":
		var args struct {
			Start []l3.NodeRef `json:"start"`
		}
		if err := json.Unmarshal(fields["start"], &args.Start); err != nil {
			return err
		}
		for _, n := range args.Start {
			record.TargetIDs = append(record.TargetIDs, n.ID)
		}
		for _, n := range result.(l3.Subgraph).Nodes {
			if n.Step > 0 {
				record.ReturnedIDs = append(record.ReturnedIDs, n.ID)
			}
		}

	case "resolve":
		for _, match := range result.(struct {
			Entities []EntityMatch `json:"entities"`
		}).Entities {
			record.ReturnedIDs = append(record.ReturnedIDs, match.ID)
		}
	}
	return c.appendAudit(ctx, caller, record)
}

func auditRefusal(ctx context.Context, name string, err error) *Error {
	if errors.Is(err, authorization.ErrUnsafe) || errors.Is(err, errAuthority) {
		return errAuthority
	}
	telemetry.Logger(ctx).ErrorContext(ctx, "auditing a read failed", "call", name, "error", err)
	return errInternal
}

func (c *Calls) appendAudit(ctx context.Context, caller Caller, audit AuditRecord) error {
	record, err := json.Marshal(audit)
	if err != nil {
		return fmt.Errorf("encoding the audit record: %w", err)
	}
	if evaluation, ok := ctx.Value(readEvaluationKey{}).(*readEvaluation); ok {
		evaluation.audit = record
		if evaluation.refresh || (evaluation.deferAudit && audit.Status == 0) {
			return nil
		}
	}
	marker, ok := ctx.Value(responseKey{}).(*responseStamp)
	if !ok || marker.stamp == (authorization.Stamp{}) {
		return errAuthority
	}
	author := connector.Identity{Source: AuditSource, Kind: connector.IdentityUser, NativeID: caller.Principal}
	participants := []connector.Participant(nil)
	if caller.Agent != "" {
		participants = []connector.Participant{{Identity: author, Role: connector.RoleAuthor}}
		author = connector.Identity{Source: AuditSource, Kind: connector.IdentityAgent, NativeID: caller.Agent}
	}
	prefix := "bundle:"
	if audit.Call != "get_bundle" {
		prefix = "handle:"
	}
	artifact := prefix + randomID()
	ev := connector.Event{
		Source:   AuditSource,
		NativeID: artifact,
		Kind:     connector.KindAudit,
		Time:     time.Now().UTC(),
		Payload: connector.Payload{
			Artifact:     artifact,
			Container:    connector.Container{Kind: connector.ContainerWorkspace, NativeID: "api"},
			Author:       &author,
			Participants: participants,
			Native:       record,
		},

		ACL: connector.ACL{{Kind: connector.ACLIdentity, Source: AuditSource, NativeID: caller.Principal}},
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("encoding audit event: %w", err)
	}
	owner := ingress.Owner(AuditSource, caller.Principal)
	envelope, err := json.Marshal(ingress.Envelope{Source: AuditSource, Caller: caller.Principal, Kind: "audit.event", Identity: artifact, Payload: payload})
	if err != nil {
		return fmt.Errorf("encoding queued audit: %w", err)
	}
	appended, err := c.security.AppendAuditAt(ctx, marker.stamp, inbox.AppendRequest{Kind: "audit.event", Owner: owner, Identity: artifact, Payload: envelope})
	if err != nil {
		return fmt.Errorf("writing the audit event: %w", err)
	}
	telemetry.Logger(ctx).DebugContext(ctx, "call audited", "audit_receipt", appended.ID, "call", audit.Call,
		"scope", audit.Scope, "principal", caller.Principal, "agent", caller.Agent)
	return nil
}

func randomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// EntityMatch is one entity `resolve` found.
type EntityMatch struct {
	ID      string   `json:"id"`
	Type    string   `json:"type"`
	Name    string   `json:"name,omitempty"`
	Owners  []string `json:"owners,omitempty"`
	Aliases []string `json:"aliases_matched,omitempty"`
	Paths   []string `json:"paths_matched,omitempty"`
}

func resolve(ctx context.Context, c *Calls, _ Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args struct {
		Text string `json:"text"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("text", args.Text); err != nil {
		return nil, err
	}
	matches, err := c.graph.ResolveFor(ctx, reader, args.Text)
	if err != nil {
		return nil, err
	}
	out := struct {
		Entities []EntityMatch `json:"entities"`
	}{Entities: []EntityMatch{}}
	for _, m := range matches {
		if !reader.InReach([]string{m.Entity.ID}) {
			continue
		}
		out.Entities = append(out.Entities, EntityMatch{
			ID: m.Entity.ID, Type: string(m.Entity.Type), Name: m.Entity.Name, Owners: m.Entity.Owners,
			Aliases: m.Aliases, Paths: m.Paths,
		})
	}
	return out, nil
}

// StanceRecord is one stance in a history.
type StanceRecord struct {
	ID        string  `json:"id"`
	Position  string  `json:"position"`
	Withdrawn bool    `json:"withdrawn,omitempty"`
	Judgement *string `json:"judgement"`
	Author    string  `json:"author,omitempty"`
	StatedAt  string  `json:"stated_at"`
	// RecordedTier is the tier the stance was written with: a record of that
	// moment, not the tier the topic stands at, which is [History.Tier].
	RecordedTier string `json:"recorded_tier"`
	Supersedes   string `json:"supersedes,omitempty"`
	// SupersedesTopic is the topic Supersedes is on where that is another
	// topic now: the edge crosses a split, or a merge since undone.
	SupersedesTopic string `json:"supersedes_topic,omitempty"`
	// SupersededBy are the stances on other topics now that supersede this
	// one, the same crossing edges seen from this end.
	SupersededBy []StanceRef `json:"superseded_by,omitempty"`
	Evidence     []string    `json:"evidence"`
}

// StanceRef is a stance on another topic.
type StanceRef struct {
	ID    string `json:"id"`
	Topic string `json:"topic_id"`
}

// OperationRecord is a merge or a split in force that shaped a topic
// (`hearsay topics` records them; l2.Operate).
type OperationRecord struct {
	ID        int64    `json:"id"`
	Kind      string   `json:"kind"`
	Topics    []string `json:"topics"`
	Name      string   `json:"name,omitempty"`
	Principal string   `json:"principal"`
	At        string   `json:"at"`
}

// History is a topic's `stance_history`: every readable stance and any
// evidence-deleted withdrawal on it, oldest first, and where the topic stands — its current stance and the
// tier computed under the policy in force for its scope, the same the bundle
// and L3 serve. Current and Tier are empty where the caller may not read the
// current stance, as the bundle leaves such a topic out.
//
// The topic is the one the topic ledger makes it now: asked for by a topic
// merged away, it is the topic that one went into, with the stances of both,
// and ID says which. Operations are the merges and splits in force that
// shaped it, oldest first.
type History struct {
	Topic      string            `json:"topic"`
	ID         string            `json:"topic_id"`
	Current    string            `json:"current,omitempty"`
	Tier       string            `json:"tier,omitempty"`
	Operations []OperationRecord `json:"operations,omitempty"`
	Stances    []StanceRecord    `json:"stances"`
}

func stanceHistory(ctx context.Context, c *Calls, _ Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args struct {
		Topic string `json:"topic"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("topic", args.Topic); err != nil {
		return nil, err
	}

	topic, err := c.graph.Topic(ctx, args.Topic)
	if errors.Is(err, l2.ErrNotFound) {
		return nil, fail(http.StatusNotFound, "no topic %q", args.Topic)
	}
	if err != nil {
		return nil, err
	}
	assessed, err := c.graph.Assess(ctx, c.authority, reader, []l2.Topic{topic})
	if err != nil {
		return nil, err
	}
	a := assessed[0]
	if !a.Access.Topic(reader, topic) {
		return nil, fail(http.StatusNotFound, "no topic %q", args.Topic)
	}
	visible := map[string]bool{}
	out := History{Topic: topic.Name, ID: topic.ID, Stances: []StanceRecord{}}
	if a.Stands && a.Access.Stance(reader, a.Standing.Current) {
		out.Current, out.Tier = a.Standing.Current.ID, string(a.Standing.Tier)
	}
	for _, op := range topic.Operations {
		out.Operations = append(out.Operations, OperationRecord{
			ID: op.ID, Kind: string(op.Kind), Topics: op.Topics, Name: op.Name, Principal: op.Principal,
			At: op.At.UTC().Format(time.RFC3339),
		})
	}
	across, err := c.readableAcross(ctx, reader, a.History)
	if err != nil {
		return nil, err
	}
	for _, st := range a.History {
		if !a.Access.Stance(reader, st) && !a.Access.Withdrawal(reader, st) {
			continue
		}
		visible[st.ID] = true
		rec := StanceRecord{
			ID: st.ID, Position: st.Position, Withdrawn: st.Withdrawn, Author: st.Author, StatedAt: st.StatedAt.UTC().Format(time.RFC3339),
			RecordedTier: string(st.Tier), Supersedes: st.Supersedes, Evidence: st.Evidence,
			Judgement: stanceJudgement(st.Judgement),
		}
		if st.SupersedesTopic != "" && across[st.Supersedes] {
			visible[st.Supersedes] = true
			rec.SupersedesTopic = st.SupersedesTopic
		}
		for _, n := range st.SupersededAcross {
			if across[n.Stance] {
				rec.SupersededBy = append(rec.SupersededBy, StanceRef{ID: n.Stance, Topic: n.Topic})
			}
		}
		out.Stances = append(out.Stances, rec)
	}
	for i := range out.Stances {
		if !visible[out.Stances[i].Supersedes] && !out.Stances[i].Withdrawn {
			out.Stances[i].Supersedes = ""
		}
	}
	return out, nil
}

func (c *Calls) readableAcross(ctx context.Context, reader l1.Reader, history []l2.Stance) (map[string]bool, error) {
	var ids []string
	for _, st := range history {
		if st.SupersedesTopic != "" {
			ids = append(ids, st.Supersedes)
		}
		for _, n := range st.SupersededAcross {
			ids = append(ids, n.Stance)
		}
	}
	out := map[string]bool{}
	for _, id := range ids {
		if _, done := out[id]; done {
			continue
		}
		out[id] = false
		st, err := c.graph.Stance(ctx, id)
		if errors.Is(err, l2.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		topic, err := c.graph.Topic(ctx, st.TopicID)
		if errors.Is(err, l2.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		assessed, err := c.graph.Assess(ctx, c.authority, reader, []l2.Topic{topic})
		if err != nil {
			return nil, err
		}
		out[id] = assessed[0].Access.Topic(reader, topic) && assessed[0].Access.Stance(reader, st)
	}
	return out, nil
}

func stanceJudgement(j l2.Judgement) *string {
	if j == l2.JudgementUnknown {
		return nil
	}
	v := string(j)
	return &v
}

func getL1(ctx context.Context, c *Calls, _ Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args struct {
		ID string `json:"id"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("id", args.ID); err != nil {
		return nil, err
	}
	doc, err := c.docs.Get(ctx, args.ID)
	if errors.Is(err, l1.ErrNotFound) || err == nil && !reader.MayRead(doc.Document) {
		return nil, fail(http.StatusNotFound, "no document %q", args.ID)
	}
	if err != nil {
		return nil, err
	}
	hidden, err := c.graph.HiddenWorkEntities(ctx, reader)
	if err != nil {
		return nil, err
	}
	return visibleDocumentEntities(doc.Document, hidden), nil
}

func visibleDocumentEntities(doc l1.Document, hidden l2.WorkEntityVisibility) l1.Document {
	doc.Scope = slices.DeleteFunc(slices.Clone(doc.Scope), func(id string) bool { return hidden.Hidden(id) })
	doc.References = slices.DeleteFunc(slices.Clone(doc.References), func(ref l1.Reference) bool { return hidden.Hidden(ref.ID) })
	return doc
}

func getL0(ctx context.Context, c *Calls, _ Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args struct {
		ID string `json:"id"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("id", args.ID); err != nil {
		return nil, err
	}
	notFound := fail(http.StatusNotFound, "no event %q", args.ID)
	ev, err := c.events.Get(ctx, args.ID)
	switch {
	case errors.Is(err, l0.ErrNotFound) || errors.Is(err, l0.ErrRetracted) || errors.Is(err, l0.ErrDeleted):
		return nil, notFound
	case err != nil:
		return nil, err
	case !reader.Allows(ev.ACL):
		return nil, notFound
	}

	current, err := c.events.Current(ctx, l0.ListOptions{Filter: l0.Filter{Source: ev.Source, Artifact: ev.Payload.Artifact}, Limit: 1})
	if err != nil {
		return nil, err
	}
	if len(current) == 1 && current[0].ID != ev.ID && !reader.Allows(current[0].ACL) {
		return nil, notFound
	}

	in, err := c.docs.ArtifactInReach(ctx, reader, ev.Source, ev.Payload.Artifact)
	if err != nil {
		return nil, err
	}
	if !in {
		return nil, notFound
	}
	return ev, nil
}

// SearchHit is one document a search found.
type SearchHit struct {
	l1.Document
	Score float64 `json:"score"`
}

// SearchResult is what `search` returns: the documents, best first, and whether
// more documents matched than they hold.
type SearchResult struct {
	Documents []SearchHit `json:"documents"`
	Truncated bool        `json:"truncated"`
}

// ReasonInvalidRequest is the code of a request refused for what it asks, where
// a call documents one: a search window that does not parse or ends before it
// begins.
const ReasonInvalidRequest = "invalid_request"

func search(ctx context.Context, c *Calls, _ Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args struct {
		Query string `json:"query"`
		Scope string `json:"scope"`
		Limit int    `json:"limit"`
		Since string `json:"since"`
		Until string `json:"until"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("query", args.Query); err != nil {
		return nil, err
	}
	hidden, err := c.graph.HiddenWorkEntities(ctx, reader)
	if err != nil {
		return nil, err
	}
	if hidden.Hidden(args.Scope) {
		reader.Effective.Grant.Scopes = principal.SomeScopes()
	}
	found, err := c.docs.Search(ctx, reader, l1.SearchOptions{
		Query: args.Query, Scope: args.Scope, Limit: args.Limit, Embedder: c.embedder,
		Since: args.Since, Until: args.Until,
	})
	if errors.Is(err, l1.ErrInvalidSearch) {
		return nil, refusal(http.StatusBadRequest, ReasonInvalidRequest, err.Error())
	}
	if err != nil {
		return nil, err
	}
	out := SearchResult{Documents: make([]SearchHit, len(found.Hits)), Truncated: found.Truncated}
	for i, h := range found.Hits {
		out.Documents[i] = SearchHit{Document: visibleDocumentEntities(h.Document, hidden), Score: h.Score}
	}
	return out, nil
}

// Asserted is what `assert` returns: the id of the L0 `assertion` event that
// carries the request. The stance follows once the assertion worker appends
// it, and `stance_history` then serves it.
type Asserted struct {
	ID string `json:"id"`
}

var errUnreadable = &Error{Status: http.StatusNotFound, Message: "the topic and the evidence are not all ones you may read"}

func assertStance(ctx context.Context, c *Calls, caller Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	if err := c.mayAssert(caller); err != nil {
		return nil, err
	}
	var args struct {
		Topic    string   `json:"topic"`
		Position string   `json:"position"`
		Evidence []string `json:"evidence"`
	}
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	if err := required("topic", args.Topic); err != nil {
		return nil, err
	}

	position, _ := l1.Scrub(strings.TrimSpace(args.Position))
	position = strings.TrimSpace(position)
	if err := required("position", position); err != nil {
		return nil, err
	}
	if len(position) > l2.MaxPosition {
		return nil, fail(http.StatusBadRequest, "position is %d bytes, and a position is at most %d", len(position), l2.MaxPosition)
	}
	evidence := l2.SortedEvidence(args.Evidence)
	if len(evidence) == 0 {
		return nil, fail(http.StatusBadRequest, "evidence is required: cite at least one L1 document id")
	}
	if len(evidence) > l2.MaxAssertionEvidence {
		return nil, fail(http.StatusBadRequest, "evidence cites %d documents, and an assertion cites at most %d", len(evidence), l2.MaxAssertionEvidence)
	}
	for _, id := range evidence {
		if strings.TrimSpace(id) == "" {
			return nil, fail(http.StatusBadRequest, "an evidence id is empty")
		}
	}

	topic, err := c.graph.Topic(ctx, args.Topic)
	if errors.Is(err, l2.ErrNotFound) {
		return nil, errUnreadable
	}
	if err != nil {
		return nil, err
	}

	proposed := l2.Stance{Evidence: evidence}
	access, err := c.graph.Access(ctx, []l2.Topic{topic}, []l2.Stance{proposed})
	if err != nil {
		return nil, err
	}
	assessed, err := c.graph.Assess(ctx, c.authority, reader, []l2.Topic{topic})
	if err != nil {
		return nil, err
	}
	if !assessed[0].Access.Topic(reader, topic) || !access.Stance(reader, proposed) {
		return nil, errUnreadable
	}

	as := l2.Assertion{Topic: topic.ID, Position: position, Evidence: evidence, Agent: caller.Agent, Principal: caller.Principal, Session: caller.Session, SessionSource: caller.SessionSource}
	native, err := json.Marshal(as)
	if err != nil {
		return nil, fmt.Errorf("encoding an assertion: %w", err)
	}
	agent := connector.Identity{Source: AuditSource, Kind: connector.IdentityAgent, NativeID: caller.Agent}
	person := connector.Identity{Source: AuditSource, Kind: connector.IdentityUser, NativeID: caller.Principal}
	nativeID := as.NativeID()
	ev := connector.Event{
		Source:   AuditSource,
		NativeID: nativeID,
		Kind:     connector.KindAssertion,
		Time:     time.Now().UTC(),
		Payload: connector.Payload{
			Artifact:  nativeID,
			Container: connector.Container{Kind: connector.ContainerWorkspace, NativeID: "api"},
			Text:      position,
			Author:    &agent,

			Participants: []connector.Participant{{Identity: person, Role: connector.RoleAuthor}},
			Native:       native,
		},

		ACL: connector.ACL{{Kind: connector.ACLIdentity, Source: AuditSource, NativeID: caller.Principal}},
	}
	id := connector.EventID(AuditSource, nativeID)
	err = pgx.BeginFunc(ctx, c.db, func(tx pgx.Tx) error {
		if _, err := l0.New(tx).Append(ctx, ev); err != nil && !errors.Is(err, l0.ErrRewrite) {
			return fmt.Errorf("writing an assertion event: %w", err)
		}
		_, err := queue.Enqueue(ctx, tx, queue.Request{Kind: l2.AssertKind(), TargetID: id, SerialKey: topic.Scope})
		return err
	})
	if err != nil {
		return nil, err
	}
	telemetry.Logger(ctx).DebugContext(ctx, "assertion written", "l0_id", id, "topic", topic.ID,
		"principal", caller.Principal, "agent", caller.Agent, "evidence", len(evidence))
	return Asserted{ID: id}, nil
}

func (c *Calls) mayAssert(caller Caller) error {
	if caller.Agent == "" {
		return fail(http.StatusForbidden, "assert is for agents: name the agent acting for you in the %s header", AgentHeader)
	}
	agent, ok := c.resolver.Principal(caller.Agent)
	if !ok || !agent.Class.Rights().Write.Has(principal.WriteAssert) {
		return fail(http.StatusForbidden, "agent %q is of class %q, which may not assert", caller.Agent, agent.Class)
	}
	return nil
}

func traverse(ctx context.Context, c *Calls, _ Caller, reader l1.Reader, raw json.RawMessage) (any, error) {
	var args l3.Query
	if err := decode(raw, &args); err != nil {
		return nil, err
	}
	result, err := l3.New(c.db).WithAuthority(c.authority).WithPrincipals(c.resolver).Traverse(ctx, reader, args)
	var validation *l3.ValidationError
	if errors.As(err, &validation) {
		return nil, fail(http.StatusBadRequest, "%s", validation.Message)
	}
	if errors.Is(err, l3.ErrStartNotFound) {
		return nil, fail(http.StatusNotFound, "no such traverse start")
	}
	if err != nil {
		return nil, errInternal
	}
	return result, nil
}
