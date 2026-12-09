package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/bundle"
	"github.com/kpenfound/hearsay/internal/store"
	"github.com/kpenfound/hearsay/internal/telemetry"
	"github.com/kpenfound/hearsay/internal/version"
)

// answer is what a call returns: the value served, and what telemetry
// records about it.
type answer struct {
	value   any
	scope   string
	results int
}

type call struct {
	client.Call
	run func(ctx context.Context, s *Server, actor Actor, args json.RawMessage) (answer, error)
}

const (
	defaultLimit = 10
	maxLimit     = 100
	maxArgsBytes = 1 << 20
)

func (s *Server) callTable() []call {
	return []call{
		{client.Call{Name: client.CallGetBundle, Description: "The context held for a scope: its entities, the decisions that stand, recent documents and open questions."}, getBundle},
		{client.Call{Name: client.CallSearch, Description: "Full-text search over documents, optionally within a scope and a time window."}, search},
		{client.Call{Name: client.CallDecisionHistory, Description: "The chain of decisions a decision document belongs to, oldest first."}, decisionHistory},
		{client.Call{Name: client.CallGetL1, Description: "One document with its text and what distilled it."}, getL1},
		{client.Call{Name: client.CallGetL0, Description: "One record as it was posted."}, getL0},
		{client.Call{Name: client.CallListSources, Description: "The sources you may read and what each holds."}, listSources},
		{client.Call{Name: client.CallListEntities, Description: "The projects and workstreams within a scope."}, listEntities},
		{client.Call{Name: client.CallListDocuments, Description: "Documents within a scope, most recently active first."}, listDocuments},
		{client.Call{Name: client.CallListDecisions, Description: "Decisions within a scope in full, newest first."}, listDecisions},
		{client.Call{Name: client.CallStatus, Description: "The service, its sources and the distillation queue.", OwnerOnly: true}, status},
		{client.Call{Name: client.CallDelete, Description: "Remove one artifact and everything derived from it.", OwnerOnly: true}, deleteArtifact},
		{client.Call{Name: client.CallRedistill, Description: "Queue documents to be distilled again.", OwnerOnly: true}, redistill},
	}
}

func (s *Server) listCalls(w http.ResponseWriter, r *http.Request) {
	actor, _, refusal := s.authenticate(r)
	if refusal != nil {
		writeJSON(w, refusal.Status, refusal)
		return
	}
	calls := []client.Call{}
	for _, c := range s.calls {
		if !c.OwnerOnly || actor.Owner {
			calls = append(calls, c.Call)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"calls": calls})
}

func (s *Server) serveCall(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	name := r.PathValue("call")
	attrs := map[string]string{"hearsay.call": name}
	out, refusal := s.dispatch(r, name, attrs)
	status := http.StatusOK
	if refusal != nil {
		status = refusal.Status
		attrs["hearsay.code"] = refusal.Code
	} else {
		attrs["hearsay.results"] = telemetry.Int(out.results)
		if out.scope != "" {
			attrs["hearsay.scope"] = out.scope
		}
	}
	attrs["hearsay.status"] = telemetry.Int(status)
	s.emit(r, "hearsay.call", started, attrs)
	if refusal != nil {
		writeJSON(w, status, refusal)
		return
	}
	writeJSON(w, status, out.value)
}

func (s *Server) dispatch(r *http.Request, name string, attrs map[string]string) (answer, *client.Error) {
	actor, as, refusal := s.authenticate(r)
	if refusal != nil {
		return answer{}, refusal
	}
	attrs["hearsay.actor"] = actor.Name
	if as != "" {
		attrs["hearsay.as"] = as
	}
	var found *call
	for i := range s.calls {
		if s.calls[i].Name == name {
			found = &s.calls[i]
		}
	}
	if found == nil {
		attrs["hearsay.call"] = "unknown"
		return answer{}, refuse(http.StatusNotFound, client.CodeNotFound, "there is no such call; GET /v1/calls lists them")
	}
	if found.OwnerOnly && !actor.Owner {
		return answer{}, refuse(http.StatusForbidden, client.CodeForbidden, "only the owner may call %s", name)
	}
	args, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, maxArgsBytes))
	if err != nil {
		return answer{}, refuse(http.StatusBadRequest, client.CodeInvalid, "the arguments could not be read")
	}
	if len(bytes.TrimSpace(args)) == 0 {
		args = []byte("{}")
	}
	out, err := found.run(r.Context(), s, actor, args)
	var refused *client.Error
	switch {
	case errors.As(err, &refused):
		return answer{}, refused
	case errors.Is(err, store.ErrNotFound):
		return answer{}, refuse(http.StatusNotFound, client.CodeNotFound, "nothing is held under that id")
	case err != nil:
		telemetry.Logger(r.Context()).ErrorContext(r.Context(), "a call failed", "call", name, "actor", actor.Name, "error", err.Error())
		return answer{}, errInternal
	}
	return out, nil
}

func decode[T any](raw json.RawMessage) (T, error) {
	var args T
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&args); err != nil {
		return args, refuse(http.StatusBadRequest, client.CodeInvalid, "the arguments are not the JSON object this call takes")
	}
	return args, nil
}

func limit(n int) (int, error) {
	switch {
	case n == 0:
		return defaultLimit, nil
	case n < 0 || n > maxLimit:
		return 0, refuse(http.StatusBadRequest, client.CodeInvalid, "limit is 1 to %d", maxLimit)
	}
	return n, nil
}

func getBundle(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.ScopeArgs](raw)
	if err != nil {
		return answer{}, err
	}
	if strings.TrimSpace(args.Scope) == "" {
		return answer{}, refuse(http.StatusBadRequest, client.CodeInvalid, "scope is required")
	}
	sc, refusal := s.scope(actor, args.Scope)
	if refusal != nil {
		return answer{}, refusal
	}
	entities, err := s.store.Entities(ctx, sc.sources, sc.scope)
	if err != nil {
		return answer{}, err
	}
	decisions, err := s.store.Decisions(ctx, sc.sources, sc.scope, 500)
	if err != nil {
		return answer{}, err
	}
	filter := store.Filter{Sources: sc.sources, Scope: sc.scope}
	filter.Kinds, filter.Limit = []string{client.KindUpdate, client.KindDocument}, bundle.MaxRecent
	recent, _, err := s.store.Documents(ctx, filter)
	if err != nil {
		return answer{}, err
	}
	filter.Limit = bundle.MaxQuestions
	questions, err := s.store.Questions(ctx, filter)
	if err != nil {
		return answer{}, err
	}
	b, _ := bundle.Trim(bundle.Build(sc.id, entities, decisions, store.Items(recent), questions), bundle.Budget)
	return answer{value: b, scope: sc.id, results: len(b.Decisions) + len(b.Recent) + len(b.OpenQuestions)}, nil
}

func search(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.SearchArgs](raw)
	if err != nil {
		return answer{}, err
	}
	if strings.TrimSpace(args.Query) == "" || len(args.Query) > 1000 {
		return answer{}, refuse(http.StatusBadRequest, client.CodeInvalid, "query is required, at most 1000 bytes")
	}
	n, err := limit(args.Limit)
	if err != nil {
		return answer{}, err
	}
	sc, refusal := s.scope(actor, args.Scope)
	if refusal != nil {
		return answer{}, refusal
	}
	filter := store.Filter{Sources: sc.sources, Scope: sc.scope, Limit: n}
	if args.Since != nil {
		filter.Since = *args.Since
	}
	if args.Until != nil {
		filter.Until = *args.Until
	}
	if !filter.Since.IsZero() && !filter.Until.IsZero() && filter.Since.After(filter.Until) {
		return answer{}, refuse(http.StatusBadRequest, client.CodeInvalid, "since is later than until")
	}
	result, err := s.store.Search(ctx, filter, args.Query)
	if err != nil {
		return answer{}, err
	}
	return answer{value: result, scope: sc.id, results: len(result.Documents)}, nil
}

func decisionHistory(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.IDArgs](raw)
	if err != nil {
		return answer{}, err
	}
	history, err := s.store.History(ctx, actor.Reads, args.ID)
	if err != nil {
		return answer{}, err
	}
	return answer{value: history, results: len(history.Decisions)}, nil
}

func getL1(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.IDArgs](raw)
	if err != nil {
		return answer{}, err
	}
	doc, err := s.store.Document(ctx, actor.Reads, args.ID)
	if err != nil {
		return answer{}, err
	}
	return answer{value: doc, scope: doc.Entity, results: 1}, nil
}

func getL0(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.IDArgs](raw)
	if err != nil {
		return answer{}, err
	}
	rec, err := s.store.Record(ctx, actor.Reads, args.ID)
	if err != nil {
		return answer{}, err
	}
	return answer{value: rec, results: 1}, nil
}

func (s *Server) sourceStatuses(ctx context.Context, names []string) ([]client.SourceStatus, error) {
	sources, err := s.store.Sources(ctx, names)
	if err != nil {
		return nil, err
	}
	for i := range sources {
		sources[i].Kind = s.cfg.Sources[sources[i].Name].Kind
	}
	return sources, nil
}

func listSources(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	if _, err := decode[struct{}](raw); err != nil {
		return answer{}, err
	}
	names := []string{}
	for _, name := range s.cfg.SourceNames() {
		for _, readable := range actor.Reads {
			if readable == name {
				names = append(names, name)
			}
		}
	}
	sources, err := s.sourceStatuses(ctx, names)
	if err != nil {
		return answer{}, err
	}
	return answer{value: map[string]any{"sources": sources}, results: len(sources)}, nil
}

func listEntities(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.ScopeArgs](raw)
	if err != nil {
		return answer{}, err
	}
	sc, refusal := s.scope(actor, args.Scope)
	if refusal != nil {
		return answer{}, refusal
	}
	entities, err := s.store.Entities(ctx, sc.sources, sc.scope)
	if err != nil {
		return answer{}, err
	}
	if entities == nil {
		entities = []client.Entity{}
	}
	return answer{value: map[string]any{"entities": entities}, scope: sc.id, results: len(entities)}, nil
}

func listDocuments(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.ListArgs](raw)
	if err != nil {
		return answer{}, err
	}
	n, err := limit(args.Limit)
	if err != nil {
		return answer{}, err
	}
	sc, refusal := s.scope(actor, args.Scope)
	if refusal != nil {
		return answer{}, refusal
	}
	filter := store.Filter{Sources: sc.sources, Scope: sc.scope, Model: args.Model, Limit: n}
	if args.Kind != "" {
		filter.Kinds = []string{args.Kind}
	}
	docs, truncated, err := s.store.Documents(ctx, filter)
	if err != nil {
		return answer{}, err
	}
	return answer{value: client.Listing{Documents: store.Items(docs), Truncated: truncated}, scope: sc.id, results: len(docs)}, nil
}

func listDecisions(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.ListArgs](raw)
	if err != nil {
		return answer{}, err
	}
	if args.Kind != "" || args.Model != "" {
		return answer{}, refuse(http.StatusBadRequest, client.CodeInvalid, "kind and model select documents, not decisions")
	}
	n, err := limit(args.Limit)
	if err != nil {
		return answer{}, err
	}
	sc, refusal := s.scope(actor, args.Scope)
	if refusal != nil {
		return answer{}, refusal
	}
	decisions, err := s.store.Decisions(ctx, sc.sources, sc.scope, n)
	if err != nil {
		return answer{}, err
	}
	if decisions == nil {
		decisions = []client.Decision{}
	}
	return answer{value: map[string]any{"decisions": decisions}, scope: sc.id, results: len(decisions)}, nil
}

func status(ctx context.Context, s *Server, _ Actor, raw json.RawMessage) (answer, error) {
	if _, err := decode[struct{}](raw); err != nil {
		return answer{}, err
	}
	names := s.cfg.SourceNames()
	sources, err := s.sourceStatuses(ctx, names)
	if err != nil {
		return answer{}, err
	}
	pending, oldest, failed, err := s.store.Queue(ctx, names)
	if err != nil {
		return answer{}, err
	}
	if failed == nil {
		failed = []client.FailedJob{}
	}
	endpoint := ""
	if s.cfg.Distill.URL != "" {
		endpoint = hostOf(s.cfg.Distill.URL)
	}
	out := client.Status{Version: version.Info().Version, Sources: sources, Failed: failed, Distill: client.DistillStatus{
		Model: s.cfg.Distill.Model, Endpoint: endpoint, ContextTokens: s.cfg.Distill.ContextTokens,
		Pending: pending, Failed: len(failed), OldestPending: oldest,
	}}
	return answer{value: out, results: len(sources)}, nil
}

func deleteArtifact(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.IDArgs](raw)
	if err != nil {
		return answer{}, err
	}
	deleted, err := s.store.Delete(ctx, actor.Reads, strings.TrimSpace(args.ID))
	if err != nil {
		return answer{}, err
	}
	telemetry.Logger(ctx).InfoContext(ctx, "the owner deleted an artifact", "source", deleted.Source, "records", deleted.Records)
	return answer{value: deleted, results: deleted.Records}, nil
}

func redistill(ctx context.Context, s *Server, actor Actor, raw json.RawMessage) (answer, error) {
	args, err := decode[client.RedistillArgs](raw)
	if err != nil {
		return answer{}, err
	}
	n, err := s.store.Redistill(ctx, actor.Reads, args.Model, args.PromptVersion)
	if err != nil {
		return answer{}, err
	}
	return answer{value: client.Redistilled{Documents: n}, results: n}, nil
}
