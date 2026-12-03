//go:build integration

package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l2"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func projectionWorld(t *testing.T) (*world, *dbtest.Activity) {
	t.Helper()
	base := dbtest.Scratch(t, "read_projection")
	cfg := base.Config()
	activity := &dbtest.Activity{}
	activity.Instrument(cfg)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	w := newWorldIn(t, pool)
	if err := w.calls.EnableReadProjections(t.Context()); err != nil {
		t.Fatal(err)
	}
	return w, activity
}

func TestWarmReadTransportsAvoidAllPostgresOperations(t *testing.T) {
	for _, transport := range []string{"http", "mcp"} {
		t.Run(transport, func(t *testing.T) {
			w, activity := projectionWorld(t)
			traverseEntity(t, w, w.scope)
			endpoint := w.sessionEndpoint(t, "warm-session")
			endpoint.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, endpoint.started)
			caller := api.Caller{Principal: "kyle", Agent: "shed", Session: "warm-session"}
			cases := []struct {
				name string
				args map[string]any
				want string
			}{
				{"get_bundle", map[string]any{"scope": w.scope}, "Move the lock"},
				{"get_l1", map[string]any{"id": w.issue}, "Move the lock"},
				{"get_l0", map[string]any{"id": connector.EventID(w.src, w.project+"#12")}, "Move the lock"},
				{"stance_history", map[string]any{"topic": l2.TopicID(w.src, w.issue, 0, "where the lock lives")}, "request path"},
				{"search", map[string]any{"query": "lock", "scope": w.scope}, "Move the lock"},
				{"resolve", map[string]any{"text": w.project}, w.project},
				{"traverse", traverseArgs("entity", w.scope, map[string]any{"edge": "documents"}), w.issue},
			}
			request := func(name string, args any) []byte {
				t.Helper()
				if transport == "http" {
					return w.http(t, caller, name, args)
				}
				body, failed := w.mcp(t, caller, name, args)
				if failed {
					t.Fatalf("MCP %s = %s", name, body)
				}
				return body
			}
			digests := map[string]int{}
			remember := func(name string, body []byte) {
				if name == "get_bundle" {
					sum := sha256.Sum256(body)
					digests["sha256:"+hex.EncodeToString(sum[:])]++
				}
			}
			for _, tc := range cases {
				first := w.http(t, caller, tc.name, tc.args)
				remember(tc.name, first)
				if !bytes.Contains(first, []byte(tc.want)) {
					t.Fatalf("%s missing expected content %q: %s", tc.name, tc.want, first)
				}
			}
			before := activity.Total()
			for _, tc := range cases {
				body := request(tc.name, tc.args)
				remember(tc.name, body)
				if !bytes.Contains(body, []byte(tc.want)) {
					t.Fatalf("%s hit lost expected content", tc.name)
				}
			}
			if got := activity.Total() - before; got != 0 {
				t.Fatalf("warm transport performed %d Postgres operations", got)
			}
			if w.pool.Stat().AcquiredConns() != 0 {
				t.Fatal("read retained a database connection")
			}
			if status := w.calls.ReadProjectionStatus(); status.Hits != uint64(len(cases)) {
				t.Fatalf("cache status = %+v", status)
			}
			f, _ := auditFixtures.Load(w.calls)
			stats, err := f.(auditFixture).backend.Stats(t.Context())
			if err != nil || stats.Pending != 2*len(cases) {
				t.Fatalf("durable response audits = %+v, %v", stats, err)
			}
			w.admitAudits(t)
			var count int
			if err := w.pool.QueryRow(t.Context(), `SELECT count(*) FROM l0_events WHERE kind='audit'`).Scan(&count); err != nil || count != 2*len(cases) {
				t.Fatalf("replayed audit count = %d, %v", count, err)
			}
			events, err := l0.New(w.pool).List(t.Context(), l0.ListOptions{Filter: l0.Filter{Kind: connector.KindAudit}, Limit: 100})
			if err != nil {
				t.Fatal(err)
			}
			for _, event := range events {
				var record api.AuditRecord
				if err := json.Unmarshal(event.Payload.Native, &record); err != nil {
					t.Fatal(err)
				}
				if record.Call == "get_bundle" {
					digests[record.Bundle]--
				}
				if record.Session != caller.Session || record.Principal != caller.Principal || record.Agent != caller.Agent {
					t.Fatalf("audit attribution = %+v", record)
				}
			}
			for digest, n := range digests {
				if n != 0 {
					t.Fatalf("response digest %s accounted %d times", digest, n)
				}
			}
		})
	}
}

func TestReadProjectionsPreserveArgumentFieldOrder(t *testing.T) {
	w, activity := projectionWorld(t)
	other := "tracker:" + w.src + ":" + w.project + "#40"
	otherDoc := w.putIn(other, w.project+"#40", "issue", 4, "A separate readable scope.", connector.ACL{{Kind: connector.ACLPublic}})
	cases := []struct {
		name  string
		args  json.RawMessage
		scope string
		doc   string
	}{
		{"lowercase first", json.RawMessage(fmt.Sprintf(`{"scope":%q,"Scope":%q}`, w.scope, other)), other, otherDoc},
		{"uppercase first", json.RawMessage(fmt.Sprintf(`{"Scope":%q,"scope":%q}`, other, w.scope)), w.scope, w.issue},
		{"repeated field", json.RawMessage(fmt.Sprintf(`{"scope":%q,"scope":%q}`, w.scope, other)), other, otherDoc},
		{"null after value", json.RawMessage(fmt.Sprintf(`{"scope":%q,"scope":null}`, w.scope)), w.scope, w.issue},
	}
	auditCounts := map[string]int{}
	digests := map[string]int{}
	check := func(phase string, mcp, warm bool) {
		t.Helper()
		for _, tc := range cases {
			t.Run(phase+"/"+tc.name, func(t *testing.T) {
				before := activity.Total()
				var body []byte
				if mcp {
					var failed bool
					body, failed = w.mcp(t, kyle, "get_bundle", tc.args)
					if failed {
						t.Fatalf("MCP get_bundle(%s) = %s", tc.args, body)
					}
				} else {
					body = w.http(t, kyle, "get_bundle", tc.args)
				}
				if b := decodeBundle(t, body); b.Scope.ID != tc.scope || !bytes.Contains(body, []byte(tc.doc)) {
					t.Fatalf("get_bundle(%s) = %s, want scope %q with document %q", tc.args, body, tc.scope, tc.doc)
				}
				if warm && activity.Total() != before {
					t.Fatal("warm bundle performed Postgres operations")
				}
				if phase == "published" && !bytes.Contains(body, []byte(`"origin":"completed_window"`)) {
					t.Fatalf("bundle was not refreshed: %s", body)
				}
				auditCounts[tc.scope]++
				sum := sha256.Sum256(body)
				digests["sha256:"+hex.EncodeToString(sum[:])]++
			})
		}
	}
	check("cold", false, false)
	check("warm", true, true)
	value, _ := auditFixtures.Load(w.calls)
	backend := value.(auditFixture).backend
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- w.calls.RunReadProjections(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	fence, err := backend.AcquireFence(t.Context(), "argument-order")
	if err != nil {
		t.Fatal(err)
	}
	a := control.Assignment{ID: "argument-order", WindowID: "argument-window", Participant: "api-reads", Stage: control.Projection, Generation: 1, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
	if _, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, 0, fence, a); err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	completion, err := control.Wait[control.Completion](wait, backend, control.Completions, a.ID, 0)
	if err != nil || !completion.Value.Complete {
		t.Fatalf("preparation = %+v, %v", completion, err)
	}
	check("prepared", false, true)
	pub := control.PublishGeneration{WindowID: a.WindowID, Generation: a.Generation, Fence: fence, CompletedAt: time.Now().UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, 0, fence, pub); err != nil {
		t.Fatal(err)
	}
	check("published", true, true)
	w.admitAudits(t)
	events, err := l0.New(w.pool).List(t.Context(), l0.ListOptions{Filter: l0.Filter{Kind: connector.KindAudit}, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		var record api.AuditRecord
		if err := json.Unmarshal(event.Payload.Native, &record); err != nil {
			t.Fatal(err)
		}
		auditCounts[record.Scope]--
		digests[record.Bundle]--
	}
	for scope, n := range auditCounts {
		if n != 0 {
			t.Errorf("scope %q has %d unaccounted response audits", scope, n)
		}
	}
	for digest, n := range digests {
		if n != 0 {
			t.Errorf("response digest %q has %d unaccounted audits", digest, n)
		}
	}
}

func TestReadProjectionsIsolateCallerSessionAndInvalidation(t *testing.T) {
	w, activity := projectionWorld(t)
	ep := w.sessionEndpoint(t, "isolation")
	ep.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, ep.started)
	request := map[string]any{"id": w.secret}
	w.http(t, kyle, "get_l1", request)
	for _, caller := range []api.Caller{shedKyle, peekKyle} {
		before := w.calls.ReadProjectionStatus().Misses
		w.http(t, caller, "get_l1", request)
		if w.calls.ReadProjectionStatus().Misses != before+1 {
			t.Fatal("agent reused another caller's authorization proof")
		}
	}
	epTwo := w.sessionEndpoint(t, "isolation-two")
	epTwo.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, epTwo.started)
	for _, session := range []string{"isolation", "isolation-two"} {
		caller := api.Caller{Principal: "kyle", Agent: "shed", Session: session}
		before := w.calls.ReadProjectionStatus().Misses
		w.http(t, caller, "get_l1", request)
		if w.calls.ReadProjectionStatus().Misses != before+1 {
			t.Fatal("session reused another session's authorization proof")
		}
	}
	if status, body := w.post(t, "/v1/get_l1", sam, string(mustJSON(t, request))); status != 404 || strings.Contains(string(body), "customer behind") {
		t.Fatalf("human isolation = %d %s", status, body)
	}
	if status, _ := w.post(t, "/v1/get_l1", api.Caller{Principal: "kyle", Agent: "shed", Session: "absent"}, string(mustJSON(t, request))); status != 404 {
		t.Fatalf("session isolation = %d", status)
	}
	before := activity.Total()
	w.http(t, kyle, "get_l1", request)
	if activity.Total() != before {
		t.Fatal("authorized result was not reusable")
	}
	f, _ := auditFixtures.Load(w.calls)
	fixture := f.(auditFixture)
	digest, err := fixture.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	safety := authorization.Authority{Backend: fixture.backend, Digest: digest}
	if _, err := safety.Begin(t.Context(), "revoke", "source", authorization.Resync); err != nil {
		t.Fatal(err)
	}
	before = activity.Total()
	for _, who := range []api.Caller{kyle, sam, shedKyle} {
		if status, body := w.post(t, "/v1/get_l1", who, string(mustJSON(t, request))); status != 503 || strings.Contains(string(body), "customer behind") {
			t.Fatalf("fenced result = %d %s", status, body)
		}
	}
	if activity.Total() != before {
		t.Fatal("untrusted fallback queried Postgres")
	}
}

func TestCompletedDeletionDropsHotRequestsAfterMissedNotification(t *testing.T) {
	w, _ := projectionWorld(t)
	w.http(t, kyle, "resolve", map[string]any{"text": "a retained request"})
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	digest, err := fixture.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	safety := authorization.Authority{Backend: fixture.backend, Digest: digest}
	fence, err := safety.Begin(t.Context(), "completed-before-subscribe", "test-scope", authorization.Deletion)
	if err != nil {
		t.Fatal(err)
	}
	if err := safety.Complete(t.Context(), fence, []inbox.Change{{Namespace: "test-cleanup", Key: "proof", Data: []byte("verified unrelated scope")}}); err != nil {
		t.Fatal(err)
	}
	stamp, err := safety.Snapshot(t.Context())
	if err != nil || stamp.RedactionEpoch != fence.Epoch {
		t.Fatalf("missed invalidation evidence = %+v, %v", stamp, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- w.calls.RunReadProjections(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	poll.Within(t, "completed deletion to discard retained requests", 5*time.Second, func() bool { return w.calls.ReadProjectionStatus().Entries == 0 })
}

func TestReadProjectionEvictionAndRestartUseAuthoritativeMisses(t *testing.T) {
	w, activity := projectionWorld(t)
	for i := 0; i < 150; i++ {
		w.http(t, kyle, "resolve", map[string]any{"text": fmt.Sprintf("absent-%d", i)})
		s := w.calls.ReadProjectionStatus()
		if s.Entries > s.EntryLimit || s.Bytes > s.ByteLimit {
			t.Fatalf("unbounded retention: %+v", s)
		}
	}
	before := activity.Total()
	w.http(t, kyle, "resolve", map[string]any{"text": "absent-0"})
	if activity.Total() == before {
		t.Fatal("evicted request did not use authoritative miss")
	}
	original := w.http(t, kyle, "get_l1", map[string]any{"id": w.issue})
	f, _ := auditFixtures.Load(w.calls)
	fixture := f.(auditFixture)
	fresh, err := api.NewCalls(w.pool, fixture.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := fresh.WithAuthorization(t.Context(), fixture.backend); err != nil {
		t.Fatal(err)
	}
	if err := fresh.EnableReadProjections(t.Context()); err != nil {
		t.Fatal(err)
	}
	before = activity.Total()
	body, err := fresh.Call(t.Context(), kyle, "get_l1", mustJSON(t, map[string]any{"id": w.issue}))
	if err != nil || activity.Total() == before || !bytes.Equal(original, body) {
		t.Fatalf("restart miss = %s, %v", body, err)
	}
}

func TestReadProjectionBytesBoundRetainedHotRequests(t *testing.T) {
	w, _ := projectionWorld(t)
	text := strings.Repeat("unmatched ", 70_000)
	for i := 0; i < 16; i++ {
		w.http(t, kyle, "resolve", map[string]any{"text": fmt.Sprint(i) + text})
		status := w.calls.ReadProjectionStatus()
		if status.Bytes > status.ByteLimit || status.Entries > status.EntryLimit {
			t.Fatalf("unbounded request retention: %+v", status)
		}
	}
	if status := w.calls.ReadProjectionStatus(); status.Entries >= 16 || status.Entries == 0 {
		t.Fatalf("byte limit did not evict hot requests: %+v", status)
	}
}

func TestPreparedReadsPublishOnlyCompletedGenerations(t *testing.T) {
	w, _ := projectionWorld(t)
	args := map[string]any{"scope": w.scope}
	old := w.http(t, kyle, "get_bundle", args)
	f, _ := auditFixtures.Load(w.calls)
	fixture := f.(auditFixture)
	backend := fixture.backend
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- w.calls.RunReadProjections(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	w.putIn(w.scope, w.project+"#99", "issue", 12, "A freshly completed window.", connector.ACL{{Kind: connector.ACLPublic}})
	fence, err := backend.AcquireFence(t.Context(), "projection-test")
	if err != nil {
		t.Fatal(err)
	}
	a := control.Assignment{ID: "prepare-one", WindowID: "window-one", Participant: "api-reads", Stage: control.Projection, Generation: 1, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
	if _, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, 0, fence, a); err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	completion, err := control.Wait[control.Completion](wait, backend, control.Completions, a.ID, 0)
	if err != nil || !completion.Value.Complete {
		t.Fatalf("preparation = %+v, %v", completion, err)
	}
	if before := w.http(t, kyle, "get_bundle", args); !bytes.Equal(old, before) {
		t.Fatal("prepared content leaked before publication")
	}
	pub := control.PublishGeneration{WindowID: a.WindowID, Generation: a.Generation, Fence: a.Fence, CompletedAt: time.Now().Add(-time.Minute).UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, 0, fence, pub); err != nil {
		t.Fatal(err)
	}
	after := w.http(t, kyle, "get_bundle", args)
	if !bytes.Contains(after, []byte("freshly completed")) || !bytes.Contains(after, []byte("completed_window")) {
		t.Fatalf("completed generation missing: %s", after)
	}
	var decoded struct {
		Freshness struct {
			Generation uint64
			Age        int64 `json:"age_seconds"`
		}
	}
	if err := json.Unmarshal(after, &decoded); err != nil || decoded.Freshness.Generation != 1 || decoded.Freshness.Age < 60 {
		t.Fatalf("completion metadata = %+v, %v", decoded, err)
	}
}

func TestReadProjectionAuditFailureWithholdsWarmResponse(t *testing.T) {
	w, activity := projectionWorld(t)
	w.http(t, kyle, "get_bundle", map[string]any{"scope": w.scope})
	ep := w.sessionEndpoint(t, "failed-audit-session")
	ep.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, ep.started)
	caller := api.Caller{Principal: "kyle", Agent: "shed", Session: "failed-audit-session"}
	w.http(t, caller, "get_l1", map[string]any{"id": w.issue})
	f, _ := auditFixtures.Load(w.calls)
	fixture := f.(auditFixture)
	store := fixture.backend
	var count int
	for {
		_, err := store.Append(t.Context(), inbox.AppendRequest{Kind: "audit.full", Owner: "filler", Identity: fmt.Sprint(count), Payload: []byte("{}")})
		if err != nil {
			break
		}
		count++
	}
	before := activity.Total()
	for _, tc := range []struct {
		caller api.Caller
		name   string
		args   map[string]any
	}{{kyle, "get_bundle", map[string]any{"scope": w.scope}}, {caller, "get_l1", map[string]any{"id": w.issue}}} {
		h, m := w.both(t, tc.caller, tc.name, tc.args)
		if h.status == 200 || !m.isError || strings.Contains(h.body, "Move the lock") || strings.Contains(m.body, "Move the lock") {
			t.Fatalf("response escaped failed audit: %+v %+v", h, m)
		}
	}
	if activity.Total() != before {
		t.Fatal("failed warm audit fell back to Postgres")
	}
}
