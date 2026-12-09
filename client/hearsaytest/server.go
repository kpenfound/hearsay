// Package hearsaytest is a stand-in Hearsay for the tests of programs that
// talk to one. It runs in memory and needs no database and no model.
//
// It accepts and refuses posted records exactly as the service does, with
// the same statuses and codes, and answers the reading calls from what it
// was posted. It distills nothing: a document's summary is the first line of
// its record, and search matches a record's own words.
package hearsaytest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/kpenfound/hearsay/client"
)

// Caller is who a token belongs to and where it may read and post.
type Caller struct {
	Name  string
	Owner bool
	Reads []string
	Posts []string
}

// Posted is one record the stand-in stored.
type Posted struct {
	Source string
	Poster string
	Record client.Record
	// Trace is the traceparent header the post carried.
	Trace string
}

type held struct {
	posted Posted
	id     int
	digest string
}

// Server is a running stand-in.
type Server struct {
	// URL is the stand-in's base URL.
	URL string

	http    *httptest.Server
	sources []string
	callers map[string]Caller

	mu      sync.Mutex
	next    int
	current map[string]held
	log     []Posted
}

// New starts a stand-in with the given sources and the callers each token
// belongs to. Close it when the test ends.
func New(sources []string, callers map[string]Caller) *Server {
	s := &Server{sources: sources, callers: callers, current: map[string]held{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hooks/{source}", s.hook)
	mux.HandleFunc("POST /v1/{call}", s.call)
	s.http = httptest.NewServer(mux)
	s.URL = s.http.URL
	return s
}

// Close stops the stand-in.
func (s *Server) Close() { s.http.Close() }

// Posted returns every record the stand-in stored, in the order it stored
// them. A refused or unchanged post is not among them.
func (s *Server) Posted() []Posted {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func refuse(w http.ResponseWriter, status int, code, message string) {
	write(w, status, client.Error{Code: code, Message: message})
}

func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) caller(w http.ResponseWriter, r *http.Request) (Caller, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	caller, known := s.callers[token]
	if !ok || !known {
		refuse(w, http.StatusUnauthorized, client.CodeUnauthorized, "the token is not one this service knows")
		return Caller{}, false
	}
	if caller.Owner {
		caller.Reads, caller.Posts = s.sources, s.sources
	}
	return caller, true
}

func key(source, artifact string) string { return source + "\x00" + artifact }

func (s *Server) hook(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.caller(w, r)
	if !ok {
		return
	}
	source := r.PathValue("source")
	if !slices.Contains(s.sources, source) || !slices.Contains(caller.Posts, source) {
		refuse(w, http.StatusForbidden, client.CodeForbidden, "you may not post to that source")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, client.MaxRecordBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			refuse(w, http.StatusRequestEntityTooLarge, client.CodeTooLarge, "a record is at most 4 MiB")
			return
		}
		refuse(w, http.StatusBadRequest, client.CodeInvalid, "the body could not be read")
		return
	}
	rec, err := client.ParseRecord(raw)
	if err != nil {
		refuse(w, http.StatusBadRequest, client.CodeInvalid, err.Error())
		return
	}
	artifact, _ := rec.Artifact()
	digest, _ := json.Marshal(rec)

	s.mu.Lock()
	defer s.mu.Unlock()
	now, isHeld := s.current[key(source, artifact)]
	live := isHeld && !now.posted.Record.Deleted
	switch {
	case rec.Deleted && !live, !rec.Deleted && live && bytes.Equal([]byte(now.digest), digest):
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if rec.Kind == client.KindDecision && !rec.Deleted {
		if reason := s.conflict(source, artifact, rec); reason != "" {
			refuse(w, http.StatusConflict, client.CodeConflict, reason)
			return
		}
	}
	s.next++
	posted := Posted{Source: source, Poster: caller.Name, Record: rec, Trace: r.Header.Get(client.HeaderTrace)}
	s.current[key(source, artifact)] = held{posted: posted, id: s.next, digest: string(digest)}
	s.log = append(s.log, posted)
	out := client.PostResult{Record: "l0:" + itoa(s.next), Stored: true}
	if !rec.Deleted {
		out.Document = "l1:" + source + ":" + artifact
	}
	write(w, http.StatusAccepted, out)
}

func itoa(n int) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

func (s *Server) live(sources []string) []held {
	var out []held
	for _, h := range s.current {
		if !h.posted.Record.Deleted && slices.Contains(sources, h.posted.Source) {
			out = append(out, h)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

func (s *Server) conflict(source, artifact string, rec client.Record) string {
	supersedes := map[string]string{}
	for _, h := range s.live([]string{source}) {
		other := h.posted.Record
		if other.Kind != client.KindDecision || other.Project != rec.Project {
			continue
		}
		at, _ := other.Artifact()
		if other.Decision == rec.Decision && at != artifact {
			return "conflict: decision " + rec.Decision + " is already held elsewhere in project " + rec.Project
		}
		supersedes[other.Decision] = other.Supersedes
	}
	for next, steps := rec.Supersedes, 0; next != "" && steps < 1000; next, steps = supersedes[next], steps+1 {
		if next == rec.Decision {
			return "conflict: decision " + rec.Decision + " would supersede itself through " + rec.Supersedes
		}
	}
	return ""
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(line)
}

func document(h held) client.Document {
	rec := h.posted.Record
	artifact, _ := rec.Artifact()
	doc := client.Document{
		ID: "l1:" + h.posted.Source + ":" + artifact, Source: h.posted.Source, Artifact: artifact, Kind: rec.Kind,
		Entity: rec.Entity(h.posted.Source), OpenQuestions: []string{}, URL: rec.URL, Author: rec.Author,
		CreatedAt: rec.CreatedAt, UpdatedAt: rec.CreatedAt, Record: "l0:" + itoa(h.id),
	}
	if !rec.UpdatedAt.IsZero() {
		doc.UpdatedAt = rec.UpdatedAt
	}
	switch rec.Kind {
	case client.KindProject, client.KindWorkstream:
		doc.Title, doc.Text = rec.Name, rec.Description
	case client.KindUpdate:
		doc.Title, doc.Text = firstLine(rec.Text), rec.Text
	case client.KindDocument:
		doc.Title, doc.Text = rec.Name, rec.Body
	case client.KindDecision:
		doc.Title, doc.Outcome = firstLine(rec.Outcome), rec.Outcome
		doc.Text = strings.TrimSpace(rec.Context + "\n" + rec.Outcome + "\n" + rec.Rationale)
	}
	doc.Summary = firstLine(doc.Text)
	return doc
}

func item(doc client.Document) client.Item {
	return client.Item{ID: doc.ID, Kind: doc.Kind, Entity: doc.Entity, Title: doc.Title, Line: doc.Summary, UpdatedAt: doc.UpdatedAt}
}

func inScope(entity, scope string) bool {
	return scope == "" || entity == scope || strings.HasPrefix(entity, scope+"#")
}

func (s *Server) decisions(sources []string, scope string) []client.Decision {
	live := s.live(sources)
	var out []client.Decision
	for _, h := range live {
		rec := h.posted.Record
		if rec.Kind != client.KindDecision {
			continue
		}
		d := client.Decision{
			ID: rec.Decision, Source: h.posted.Source, Project: rec.Project, Workstream: rec.Workstream, Entity: rec.Entity(h.posted.Source),
			Document: document(h).ID, Context: rec.Context, Outcome: rec.Outcome, Rationale: rec.Rationale, RejectedOptions: rec.RejectedOptions,
			Decider: rec.Decider, Poster: h.posted.Poster, Author: rec.Author, Question: rec.Question, PullRequest: rec.PullRequest,
			SpecDocument: rec.SpecDocument, Supersedes: rec.Supersedes, Status: client.DecisionCurrent, DecidedAt: rec.CreatedAt,
		}
		for _, other := range live {
			o := other.posted.Record
			if o.Kind == client.KindDecision && other.posted.Source == d.Source && o.Project == d.Project && o.Supersedes == d.ID {
				d.SupersededBy, d.Status = o.Decision, client.DecisionSuperseded
			}
		}
		project := client.EntityID(d.Source, d.Project, "")
		switch {
		case inScope(d.Entity, scope):
		case d.Entity == project && strings.HasPrefix(scope, project+"#"):
			d.Inherited = true
		default:
			continue
		}
		out = append(out, d)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].DecidedAt.After(out[j].DecidedAt) })
	return out
}

func (s *Server) scope(caller Caller, scope string) (sources []string, entity string, ok bool) {
	switch {
	case scope == "":
		return caller.Reads, "", true
	case slices.Contains(s.sources, scope):
		return []string{scope}, "", slices.Contains(caller.Reads, scope)
	}
	parts := strings.SplitN(scope, ":", 3)
	if len(parts) != 3 || parts[0] != "work" {
		return nil, "", false
	}
	return []string{parts[1]}, scope, slices.Contains(caller.Reads, parts[1])
}

func (s *Server) call(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.caller(w, r)
	if !ok {
		return
	}
	var args struct {
		Scope string `json:"scope"`
		Query string `json:"query"`
		ID    string `json:"id"`
		Kind  string `json:"kind"`
	}
	if raw, _ := io.ReadAll(r.Body); len(bytes.TrimSpace(raw)) > 0 && json.Unmarshal(raw, &args) != nil {
		refuse(w, http.StatusBadRequest, client.CodeInvalid, "the arguments are not the JSON object this call takes")
		return
	}
	sources, entity, readable := s.scope(caller, args.Scope)
	if !readable {
		refuse(w, http.StatusNotFound, client.CodeNotFound, "nothing is held for that scope")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var docs []client.Document
	for _, h := range s.live(sources) {
		if doc := document(h); inScope(doc.Entity, entity) {
			docs = append(docs, doc)
		}
	}
	switch r.PathValue("call") {
	case client.CallGetBundle:
		b := client.Bundle{Scope: client.BundleScope{ID: args.Scope, Entities: []client.Entity{}}, Decisions: []client.Decision{},
			Recent: []client.Item{}, OpenQuestions: []client.Question{}, Handles: []string{client.CallGetL1, client.CallGetL0, client.CallSearch, client.CallDecisionHistory}}
		for _, d := range s.decisions(sources, entity) {
			if d.Status == client.DecisionCurrent {
				d.Context, d.Rationale, d.RejectedOptions = "", "", nil
				b.Decisions = append(b.Decisions, d)
			}
		}
		for _, doc := range docs {
			switch doc.Kind {
			case client.KindProject, client.KindWorkstream:
				b.Scope.Entities = append(b.Scope.Entities, client.Entity{ID: doc.Entity, Source: doc.Source, Kind: doc.Kind, Name: doc.Title, UpdatedAt: doc.UpdatedAt})
			case client.KindUpdate, client.KindDocument:
				b.Recent = append(b.Recent, item(doc))
			}
		}
		write(w, http.StatusOK, b)
	case client.CallListDecisions:
		write(w, http.StatusOK, map[string]any{"decisions": append([]client.Decision{}, s.decisions(sources, entity)...)})
	case client.CallDecisionHistory:
		all := s.decisions(caller.Reads, "")
		var chain []client.Decision
		for _, d := range all {
			if d.Document == args.ID {
				chain = []client.Decision{d}
			}
		}
		if chain == nil {
			refuse(w, http.StatusNotFound, client.CodeNotFound, "nothing is held under that id")
			return
		}
		for grew := true; grew; {
			grew = false
			for _, d := range all {
				in := slices.ContainsFunc(chain, func(c client.Decision) bool { return c.ID == d.ID && c.Source == d.Source && c.Project == d.Project })
				linked := slices.ContainsFunc(chain, func(c client.Decision) bool {
					return c.Source == d.Source && c.Project == d.Project && (c.Supersedes == d.ID || d.Supersedes == c.ID || (c.Question != "" && c.Question == d.Question))
				})
				if !in && linked {
					chain, grew = append(chain, d), true
				}
			}
		}
		sort.SliceStable(chain, func(i, j int) bool { return chain[i].DecidedAt.Before(chain[j].DecidedAt) })
		write(w, http.StatusOK, client.History{Decisions: chain})
	case client.CallSearch:
		result := client.SearchResult{Documents: []client.Hit{}}
		for _, doc := range docs {
			if strings.Contains(strings.ToLower(doc.Title+"\n"+doc.Text), strings.ToLower(args.Query)) {
				result.Documents = append(result.Documents, client.Hit{Item: item(doc), Score: 1})
			}
		}
		write(w, http.StatusOK, result)
	case client.CallGetL1:
		for _, doc := range docs {
			if doc.ID == args.ID {
				write(w, http.StatusOK, doc)
				return
			}
		}
		refuse(w, http.StatusNotFound, client.CodeNotFound, "nothing is held under that id")
	case client.CallListDocuments:
		listing := client.Listing{Documents: []client.Item{}}
		for _, doc := range docs {
			if args.Kind == "" || doc.Kind == args.Kind {
				listing.Documents = append(listing.Documents, item(doc))
			}
		}
		write(w, http.StatusOK, listing)
	default:
		refuse(w, http.StatusNotFound, client.CodeNotFound, "the stand-in does not answer that call")
	}
}
