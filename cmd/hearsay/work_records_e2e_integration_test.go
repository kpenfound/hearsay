//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/bundle"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/l3"
	"github.com/kpenfound/hearsay/internal/service/api"
	"github.com/kpenfound/hearsay/internal/telemetry/logtest"
	"github.com/kpenfound/hearsay/internal/window"
)

type modelStub struct {
	mu      sync.Mutex
	prompts []string
	schemas map[string]int
}

func (m *modelStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	serveModelStub(w, r, m.structured, m.judge)
}

func (m *modelStub) structured(tool, text string, properties map[string]json.RawMessage) (any, bool) {
	m.mu.Lock()
	m.prompts = append(m.prompts, text)
	if m.schemas == nil {
		m.schemas = map[string]int{}
	}
	m.schemas[tool]++
	m.mu.Unlock()
	if _, ok := properties["assertions"]; ok {
		return map[string]any{"assertions": []any{}}, true
	}
	if _, ok := properties["summary"]; ok {
		first, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
		return map[string]any{"summary": first}, true
	}
	return nil, false
}

func (m *modelStub) judge(state string, ids []string) map[string]float64 {
	m.mu.Lock()
	m.prompts = append(m.prompts, state)
	m.mu.Unlock()
	answers := map[string]float64{}
	for _, id := range ids {
		answers[id] = 0.02
	}
	return answers
}

func (m *modelStub) sawText(s string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.ContainsFunc(m.prompts, func(p string) bool { return strings.Contains(p, s) })
}

func e2eConfig(t *testing.T, stubURL string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "config.md"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile("(?s)<!-- example: work-authority/hearsay.yaml -->\n```yaml\n(.*?)```").FindSubmatch(raw)
	if m == nil {
		t.Fatal("docs/config.md has no work-authority example")
	}
	text := string(m[1])
	const owner = "  - id: kyle\n    kind: human\n"
	if !strings.Contains(text, owner) {
		t.Fatalf("the documented pair no longer lists kyle as a bare human principal:\n%s", text)
	}
	text = strings.Replace(text, owner, "  - id: kyle\n    kind: human\n    token_env: HEARSAY_E2E_KYLE_TOKEN\n  - id: ann\n    kind: human\n    token_env: HEARSAY_E2E_ANN_TOKEN\n", 1)
	return text + e2eLLMSection(stubURL)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

type e2eRun struct {
	t           *testing.T
	hooks       string
	controlAddr string
	apiAddr     string
	tokens      map[string]string
	stderr      *logtest.Buffer
	evidence    string
}

func (r *e2eRun) post(source string, fields map[string]any) (int, string) {
	r.t.Helper()
	body, err := json.Marshal(fields)
	if err != nil {
		r.t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(r.t.Context(), http.MethodPost, "http://"+r.hooks+"/hooks/"+source, bytes.NewReader(body))
	if err != nil {
		r.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+r.tokens["osmia"])
	req.Header.Set("Content-Type", "application/json")
	return r.do(req)
}

func (r *e2eRun) do(req *http.Request) (int, string) {
	r.t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatalf("%s %s: %v\n%s", req.Method, req.URL, err, r.stderr.String())
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

func (r *e2eRun) must(source string, fields map[string]any) inbox.Receipt {
	r.t.Helper()
	code, body := r.post(source, fields)
	if code != http.StatusAccepted {
		r.t.Fatalf("POST /hooks/%s %v = %d %s\n%s", source, fields, code, body, r.stderr.String())
	}
	var queued push.Queued
	if err := json.Unmarshal([]byte(body), &queued); err != nil || queued.Status != "queued" || queued.Receipt.ID == "" {
		r.t.Fatalf("POST /hooks/%s = %s, %v; want queued receipt", source, body, err)
	}
	r.t.Logf("POST /hooks/%-14s 202 %-9s %v", source, fields["kind"], recordID(fields))
	return queued.Receipt
}

func recordID(fields map[string]any) string {
	for _, k := range []string{"decision", "document", "workstream", "project"} {
		if id, ok := fields[k]; ok {
			s := fmt.Sprint(id)
			if ws, ok := fields["workstream"]; ok && k != "workstream" {
				s += " (workstream " + fmt.Sprint(ws) + ")"
			}
			return s
		}
	}
	return ""
}

func (r *e2eRun) read(who, call string, args any) (int, []byte) {
	r.t.Helper()
	body, _ := json.Marshal(args)
	req, err := http.NewRequestWithContext(r.t.Context(), http.MethodPost, "http://"+r.apiAddr+"/v1/"+call, bytes.NewReader(body))
	if err != nil {
		r.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(api.PrincipalHeader, who)
	req.Header.Set(api.AuthorizationHeader, "Bearer "+r.tokens[who])
	code, got := r.do(req)
	return code, []byte(got)
}

func (r *e2eRun) keep(name string, raw []byte) {
	r.t.Helper()
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") != nil {
		pretty.Reset()
		pretty.Write(raw)
	}
	r.t.Logf("---- %s ----\n%s", name, pretty.String())
	if r.evidence != "" {
		_ = os.WriteFile(filepath.Join(r.evidence, name+".json"), append(pretty.Bytes(), '\n'), 0o644)
	}
}

func (r *e2eRun) bundle(who, scope string) (bundle.Bundle, []byte) {
	r.t.Helper()
	code, raw := r.read(who, "get_bundle", map[string]string{"scope": scope})
	if code != http.StatusOK {
		r.t.Fatalf("get_bundle(%s) as %s = %d %s", scope, who, code, raw)
	}
	var b bundle.Bundle
	if err := json.Unmarshal(raw, &b); err != nil {
		r.t.Fatal(err)
	}
	return b, raw
}

func (r *e2eRun) traverse(who, scope string, steps ...string) (l3.Subgraph, []byte, int) {
	r.t.Helper()
	var s []map[string]string
	for _, e := range steps {
		s = append(s, map[string]string{"edge": e})
	}
	code, raw := r.read(who, "traverse", map[string]any{"start": []map[string]string{{"type": "entity", "id": scope}}, "steps": s})
	var g l3.Subgraph
	if code == http.StatusOK {
		if err := json.Unmarshal(raw, &g); err != nil {
			r.t.Fatal(err)
		}
	}
	return g, raw, code
}

type entry struct {
	Status, SupersededBy, Tier, Decider, Outcome string
}

func (r *e2eRun) log(scope string, b bundle.Bundle) map[string]entry {
	r.t.Helper()
	out := map[string]entry{}
	for _, s := range b.Stances {
		if s.Decision == nil {
			continue
		}
		if _, dup := out[s.Decision.ID]; dup {
			r.t.Errorf("decision %s is served twice by get_bundle(%s)", s.Decision.ID, scope)
		}
		out[s.Decision.ID] = entry{s.Decision.Status, s.Decision.SupersededBy, s.Tier, s.Decision.Decider, s.Current}
	}
	return out
}

func (r *e2eRun) traversedLog(scope string, g l3.Subgraph) map[string]entry {
	r.t.Helper()
	out := map[string]entry{}
	for _, n := range g.Nodes {
		if n.Type != "topic" || n.Decision == nil {
			continue
		}
		if _, dup := out[n.Decision.ID]; dup {
			r.t.Errorf("decision %s is served twice by traverse(%s)", n.Decision.ID, scope)
		}
		out[n.Decision.ID] = entry{n.Decision.Status, n.Decision.SupersededBy, n.Tier, n.Decision.Decider, fmt.Sprint(n.Current)}
	}
	return out
}

func TestWorkRecordsEndToEnd(t *testing.T) {

	stub := &modelStub{}
	stubServer := httptest.NewServer(stub)
	t.Cleanup(stubServer.Close)

	dir := writeStackConfig(t, e2eConfig(t, stubServer.URL))
	tokens := map[string]string{"osmia": "e2e-osmia-token", "kyle": "e2e-kyle-token", "ann": "e2e-ann-token"}
	database := dbtest.Create(t, "e2e")
	t.Setenv("HEARSAY_DATABASE_URL", database)
	t.Setenv("HEARSAY_OSMIA_TOKEN", tokens["osmia"])
	t.Setenv("HEARSAY_E2E_KYLE_TOKEN", tokens["kyle"])
	t.Setenv("HEARSAY_E2E_ANN_TOKEN", tokens["ann"])
	t.Setenv("HEARSAY_E2E_MODEL_KEY", "model-stub-key")
	t.Setenv("HEARSAY_DISTILL_QUIET", "0")

	r := newE2ERun(t, tokens)
	clock := &admittedStackClock{now: time.Now(), admit: make(chan struct{})}
	stop, _, _ := r.startAllWithClock(dir, clock, "/healthz")
	drainer := r.ingestion(dir, database)
	pool, err := db.Connect(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	prior, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prior.Rollback(context.WithoutCancel(t.Context())) }()
	if _, err := prior.Exec(t.Context(), `SELECT pg_current_xact_id()`); err != nil {
		t.Fatal(err)
	}
	defer func() {
		r.recordFailureState(drainer.Backend, dir, database, clock)
		stop()
		if t.Failed() {
			t.Logf("hearsay all log:\n%s", r.stderr.String())
		}
	}()

	container := "not detected as a container"
	for _, marker := range []string{"/.dockerenv", "/run/.containerenv"} {
		if _, err := os.Stat(marker); err == nil {
			container = "container (" + marker + " exists)"
		}
	}
	t.Logf("EVIDENCE: `hearsay all` (connectors %s, API %s, distiller, assertion worker), run in-process by cmd/hearsay's run() against Postgres, scratch database; environment: %s", r.hooks, r.apiAddr, container)
	t.Logf("EVIDENCE: the model provider is replaced by a local stub at %s for the distill and assert tiers (base_url); it answers a one-line summary and no stances", stubServer.URL)

	const (
		project = "payments"
		stream  = "retry"
		proj    = "work:projects:" + project
		strm    = proj + "#" + stream
	)
	ts := func(n int) string {
		return time.Date(2026, 11, 1, 12, n, 0, 0, time.UTC).Format(time.RFC3339)
	}
	r.must("projects", map[string]any{"kind": "project", "project": project, "name": "Payments rewrite", "description": "Move settlement off the legacy queue.", "author": "kyle", "created_at": ts(0), "updated_at": ts(0)})
	r.must("projects", map[string]any{"kind": "workstream", "project": project, "workstream": stream, "name": "Retry policy", "created_at": ts(1)})
	r.must("projects-owner", map[string]any{"kind": "document", "project": project, "document": "charter", "name": "Charter", "body": "# Charter\n\nPayments never settle twice.", "author": "kyle", "created_at": ts(2), "updated_at": ts(2)})
	r.must("projects-owner", map[string]any{"kind": "document", "project": project, "workstream": stream, "document": "seal-1", "name": "Retry policy sealed spec", "body": "# Retry policy\n\nCap retries at 5 with jittered backoff.\n\n## Out of scope\n\nThe queue's internals.", "author": "kyle", "created_at": ts(3), "updated_at": ts(3)})
	r.must("projects-owner", map[string]any{"kind": "decision", "project": project, "decision": "ruling-0", "outcome": "Settle through the new queue only.", "decider": "owner", "author": "kyle", "created_at": ts(4), "updated_at": ts(4)})
	r.must("projects-owner", map[string]any{"kind": "decision", "project": project, "workstream": stream, "decision": "ruling-1", "context": "Settlement calls fail transiently under load.", "outcome": "Cap retries at five attempts.", "rationale": "Five attempts cover the observed outage window.", "rejected_options": []string{"Unbounded retries"}, "decider": "owner", "spec_document": "seal-1", "question": "q-1", "author": "kyle", "created_at": ts(5), "updated_at": ts(5)})
	r.must("projects", map[string]any{"kind": "decision", "project": project, "workstream": stream, "decision": "assume-1", "outcome": "Assume a retry cap of three until the owner rules.", "decider": "chief_of_staff", "created_at": ts(6), "updated_at": ts(6)})
	r.must("projects", map[string]any{"kind": "decision", "project": project, "workstream": stream, "decision": "assume-2", "outcome": "Assume a retry cap of four, pending the sealed spec.", "decider": "chief_of_staff", "supersedes": "assume-1", "created_at": ts(7), "updated_at": ts(7)})
	lastReceipt := r.must("projects", map[string]any{"kind": "decision", "project": project, "workstream": stream, "decision": "relay-1", "outcome": "Relayed: the owner wants jitter on every retry.", "decider": "owner", "author": "kyle", "created_at": ts(8), "updated_at": ts(8)})

	if status := r.receipt("projects", lastReceipt.ID); status.Status != inbox.Pending {
		t.Fatalf("accepted receipt = %+v, want pending before admission", status)
	}
	r.drain(drainer, lastReceipt.ID)
	if status := r.receipt("projects", lastReceipt.ID); status.Status != inbox.Committed {
		t.Fatalf("replayed receipt = %+v, want committed", status)
	}

	conflict := r.must("projects-owner", map[string]any{"kind": "decision", "project": project, "workstream": stream, "decision": "assume-1", "outcome": "Again.", "decider": "owner", "author": "kyle", "created_at": ts(9), "updated_at": ts(9)})
	r.drain(drainer, conflict.ID)
	if status := r.receipt("projects-owner", conflict.ID); status.Status != inbox.Terminal || status.Code != "refused" {
		t.Errorf("a decision id held on the work source, posted on the owner source = %+v, want terminal refusal", status)
	}

	want := map[string]entry{
		"ruling-1": {"current", "", "ratified", "owner", "Cap retries at five attempts."},
		"assume-1": {"superseded", "assume-2", "inferred", "chief_of_staff", "Assume a retry cap of three until the owner rules."},
		"assume-2": {"current", "", "inferred", "chief_of_staff", "Assume a retry cap of four, pending the sealed spec."},
		"relay-1":  {"current", "", "inferred", "owner", "Relayed: the owner wants jitter on every retry."},
	}
	wantStream := map[string]entry{"ruling-0": {"current", "", "ratified", "owner", "Settle through the new queue only."}}
	for k, v := range want {
		wantStream[k] = v
	}
	wantProject := map[string]entry{"ruling-0": wantStream["ruling-0"]}

	if code, raw := r.read("kyle", "get_bundle", map[string]string{"scope": strm}); !temporaryAuthorizationDenial(code, raw) {
		t.Fatalf("bundle after receipt replay before derived reconciliation = %d %s, want authorization-unavailable 503", code, raw)
	}

	feedHeld := true
	var last map[string]entry
	waitUntil(t, "the records being served as expected", 3*time.Minute, r.stderr, func() string {
		status, err := window.ReadStatus(t.Context(), drainer.Backend, clock.Now())
		if err != nil {
			t.Fatalf("reading private window status: %v", err)
		}
		if status.State == "complete" && feedHeld {
			if status.Window.Cutoff < conflict.Sequence {
				t.Fatalf("completed cutoff = %d, excludes last receipt sequence %d", status.Window.Cutoff, conflict.Sequence)
			}
			changes, err := l0.New(pool).Changes(t.Context(), l0.Cursor{}, l0.Filter{Source: "projects"}, 1)
			if err != nil || len(changes) != 0 {
				t.Fatalf("feed behind older transaction = %+v, %v, want no eligible events", changes, err)
			}
			if err := prior.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			feedHeld = false
		}
		bundles := make(map[string]bundle.Bundle, 2)
		for _, scope := range []string{strm, proj} {
			code, raw := r.read("kyle", "get_bundle", map[string]string{"scope": scope})
			if temporaryAuthorizationDenial(code, raw) {
				clock.advance()
				return string(raw)
			}
			var b bundle.Bundle
			if code != http.StatusOK || json.Unmarshal(raw, &b) != nil {
				t.Fatalf("get_bundle(%s) as kyle = %d %s", scope, code, raw)
			}
			bundles[scope] = b
		}
		b, pb := bundles[strm], bundles[proj]
		last = r.log(strm, b)
		if status.State == "complete" && fmt.Sprint(last) == fmt.Sprint(wantStream) && fmt.Sprint(r.log(proj, pb)) == fmt.Sprint(wantProject) && len(b.Anchors) > 0 && len(pb.Anchors) > 0 {
			return ""
		}
		clock.advance()
		return fmt.Sprintf("window state=%s stage=%s failure=%s; served on %s: %v, want: %v", status.State, status.Window.Stage, status.Failure, strm, last, wantStream)
	})

	var specIDs []string
	for _, c := range []struct {
		scope string
		name  string
		want  map[string]entry
		spec  string
		body  string
	}{{proj, "project", wantProject, "# Charter", "Payments never settle twice."}, {strm, "workstream", wantStream, "# Retry policy", "Cap retries at 5 with jittered backoff."}} {
		b, raw := r.bundle("kyle", c.scope)
		r.keep("get_bundle-"+c.name+"-as-kyle", raw)
		if got := r.log(c.scope, b); fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("get_bundle(%s) serves %v, want %v", c.scope, got, c.want)
		}
		if len(b.Conflicts) > 0 {
			t.Errorf("get_bundle(%s) serves conflicts %+v: a supersession is a replacement, not a disagreement", c.scope, b.Conflicts)
		}
		for _, s := range b.Stances {
			if s.Tier == "contested" {
				t.Errorf("get_bundle(%s) serves %q as contested", c.scope, s.Current)
			}
		}
		found := false
		for _, a := range b.Anchors {
			if a.Line != c.spec {
				continue
			}
			found = true
			specIDs = append(specIDs, a.L1)
			code, raw := r.read("kyle", "get_l1", map[string]string{"id": a.L1})
			var doc l1.Stored
			if code != http.StatusOK || json.Unmarshal(raw, &doc) != nil {
				t.Errorf("get_l1(%s) = %d %s", a.L1, code, raw)
				continue
			}
			if !strings.Contains(doc.RawText, c.body) {
				t.Errorf("anchor %s of %s says %q, want %q in it", a.L1, c.scope, doc.RawText, c.body)
			}
			if doc.ArtifactClass != config.ArtifactSpec || doc.Source.System != "projects-owner" || !slices.Contains(doc.Scope, c.scope) {
				t.Errorf("anchor %s of %s = class %s source %s scope %v, want a spec from projects-owner about the entity", a.L1, c.scope, doc.ArtifactClass, doc.Source.System, doc.Scope)
			}
		}
		if !found {
			t.Errorf("get_bundle(%s) has no anchor %q: %+v", c.scope, c.spec, b.Anchors)
		}

		g, raw, code := r.traverse("kyle", c.scope, "topics", "stances")
		if code != http.StatusOK {
			t.Fatalf("traverse(%s, topics, stances) as kyle = %d %s", c.scope, code, raw)
		}
		r.keep("traverse-"+c.name+"-topics-stances-as-kyle", raw)
		if got := r.traversedLog(c.scope, g); fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("traverse(%s) serves %v, want %v", c.scope, got, c.want)
		}
		g, raw, code = r.traverse("kyle", c.scope, "documents")
		if code != http.StatusOK {
			t.Fatalf("traverse(%s, documents) as kyle = %d %s", c.scope, code, raw)
		}
		r.keep("traverse-"+c.name+"-documents-as-kyle", raw)
		specs := 0
		for _, n := range g.Nodes {
			if n.Type == "document" && n.Class == string(config.ArtifactSpec) {
				specs++
			}
		}
		if specs == 0 {
			t.Errorf("traverse(%s, documents) serves no spec document: %s", c.scope, raw)
		}
	}

	_, unknown := r.read("ann", "get_bundle", map[string]string{"scope": "work:projects:no-such-project"})
	for _, scope := range []string{proj, strm} {
		code, raw := r.read("ann", "get_bundle", map[string]string{"scope": scope})
		r.keep("get_bundle-"+map[bool]string{false: "project", true: "workstream"}[strings.Contains(scope, "#")]+"-as-ann", raw)
		if code != http.StatusOK || strings.ReplaceAll(string(raw), scope, "SCOPE") != strings.ReplaceAll(string(unknown), "work:projects:no-such-project", "SCOPE") {
			t.Errorf("ann reads get_bundle(%s) = %d %s, want what an unknown scope gets: %s", scope, code, raw, unknown)
		}
		for _, steps := range [][]string{{"topics", "stances"}, {"documents"}} {
			if _, raw, code := r.traverse("ann", scope, steps...); code == http.StatusOK {
				t.Errorf("ann traverses %s %v: %s", scope, steps, raw)
			} else {
				t.Logf("traverse(%s, %v) as ann = %d %s", scope, steps, code, strings.TrimSpace(string(raw)))
			}
		}
		code, raw = r.read("ann", "search", map[string]any{"query": "retries", "scope": scope})
		if strings.Contains(string(raw), "retries") && !strings.Contains(string(raw), `"documents":[]`) {
			t.Errorf("ann searches %s = %d %s, want nothing", scope, code, raw)
		}
	}
	ids := slices.Clone(specIDs)
	b, _ := r.bundle("kyle", strm)
	for _, s := range b.Stances {
		if s.Decision != nil {
			ids = append(ids, s.Decision.L1)
		}
	}
	for _, id := range ids {
		if code, raw := r.read("kyle", "get_l1", map[string]string{"id": id}); code != http.StatusOK {
			t.Errorf("kyle fetches %s = %d %s, want it served", id, code, raw)
		}
		if code, raw := r.read("ann", "get_l1", map[string]string{"id": id}); code == http.StatusOK {
			t.Errorf("ann fetches %s = %d %s, want it refused", id, code, raw)
		}
	}
	t.Logf("direct fetch (get_l1) of %d spec/decision documents: served to kyle, refused to ann", len(ids))

	for _, text := range []string{"Settle through the new queue only.", "Cap retries at five attempts.", "Assume a retry cap of three", "Assume a retry cap of four", "Relayed: the owner wants jitter"} {
		if stub.sawText(text) {
			t.Errorf("the model stub was sent decision text %q: a decision must be placed with no model call", text)
		}
	}
	stub.mu.Lock()
	t.Logf("EVIDENCE: model stub received %v calls (by schema); none carried a decision's text", stub.schemas)
	stub.mu.Unlock()
}
