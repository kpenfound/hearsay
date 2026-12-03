//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/conversation"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service/api"
	"github.com/kpenfound/hearsay/internal/window"
)

type observedStub struct {
	conversationStub
	mu      sync.Mutex
	observe func(tool string) bool
}

func (s *observedStub) watch(observe func(tool string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observe = observe
}

func (s *observedStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	serveModelStub(w, r, func(tool, text string, properties map[string]json.RawMessage) (any, bool) {
		s.mu.Lock()
		observe := s.observe
		s.mu.Unlock()
		if observe != nil && !observe(tool) {
			return nil, false
		}
		if answer, ok := s.structured(tool, text, properties); ok {
			return answer, true
		}
		if _, ok := properties["summary"]; ok {
			return map[string]any{"summary": "A note."}, true
		}
		return nil, false
	}, s.judge)
}

func servicesConfig(t *testing.T, stubURL string) string {
	t.Helper()
	text := conversationConfig(t, stubURL)
	for _, r := range [][2]string{
		{"        ENG: [{kind: public}]\n", "        ENG: [{kind: public}]\n      ticket_acl: true\n"},
		{"sources:\n", "sources:\n  - id: sessions\n    type: agent\n    containers: [kern]\n"},
		{"      - source: kern\n        native_id: kyle\n", "      - source: kern\n        native_id: kyle\n      - source: sessions\n        native_id: kyle\n"},
		{"      - source: kern\n        native_id: kern\n", "      - source: kern\n        native_id: kern\n      - source: sessions\n        native_id: kern\n"},
	} {
		if !strings.Contains(text, r[0]) {
			t.Fatalf("the conversation configuration does not have %q", r[0])
		}
		text = strings.Replace(text, r[0], r[1], 1)
	}
	return text
}

type servicesWorld struct {
	*serviceStack
	stub *observedStub
}

func newServicesWorld(t *testing.T, clock window.Clock, edits ...func(string) string) *servicesWorld {
	t.Helper()
	parallelStacks <- struct{}{}
	t.Cleanup(func() { <-parallelStacks })
	stub := &observedStub{}
	server := httptest.NewServer(stub)
	t.Cleanup(server.Close)
	text := servicesConfig(t, server.URL)
	for _, edit := range edits {
		text = edit(text)
	}
	dir := writeStackConfig(t, text)
	r := newE2ERun(t, serviceTokens())
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for line := range strings.Lines(r.stderr.String()) {
			if strings.Contains(line, `"level":"ERROR"`) {
				t.Logf("service error: %s", strings.TrimSpace(line))
			}
		}
	})
	stack := newServiceStack(t, r, dir, dbtest.Create(t, "services_e2e"), clock)
	stack.env, stack.supervised = serviceEnvironment(r.tokens), true
	return &servicesWorld{serviceStack: stack, stub: stub}
}

func serviceTokens() map[string]string {
	return map[string]string{"kyle": "e2e-kyle-token", "ann": "e2e-ann-token", "kern": "e2e-kern-token", "scout": "e2e-scout-token", "tracker": "e2e-tracker-token"}
}

func serviceEnvironment(tokens map[string]string) []string {
	return []string{"HEARSAY_E2E_KYLE_TOKEN=" + tokens["kyle"], "HEARSAY_E2E_ANN_TOKEN=" + tokens["ann"], "HEARSAY_KERN_TOKEN=" + tokens["kern"],
		"HEARSAY_E2E_SCOUT_TOKEN=" + tokens["scout"], "HEARSAY_E2E_TRACKER_TOKEN=" + tokens["tracker"],
		"HEARSAY_E2E_CODE_TOKEN=e2e-code-token", "HEARSAY_E2E_CODE_HOOK=" + codeHook,
		"HEARSAY_E2E_MODEL_KEY=model-stub-key", "HEARSAY_DISTILL_QUIET=0"}
}

func (w *servicesWorld) post(source, token string, body map[string]any) (int, string) {
	w.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		w.t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(w.t.Context(), http.MethodPost, "http://"+w.hooks+"/hooks/"+source, bytes.NewReader(raw))
	if err != nil {
		w.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if exchange, ok := body["exchange"]; ok {
		req.Header.Set("Idempotency-Key", fmt.Sprint(exchange))
	}
	return w.do(req)
}

func message(exchange, text string, minute int) map[string]any {
	return map[string]any{"owner": "kyle", "conversation": "conv-1", "exchange": exchange, "role": "owner",
		"time": time.Date(2026, 11, 20, 9, minute, 0, 0, time.UTC).Format(time.RFC3339), "text": text}
}

func (w *servicesWorld) say(exchange, text string, minute int) inbox.Receipt {
	w.t.Helper()
	code, raw := w.post("kern", w.tokens["kern"], message(exchange, text, minute))
	var queued conversation.Accepted
	if err := json.Unmarshal([]byte(raw), &queued); err != nil || code != http.StatusAccepted || queued.Status != conversation.Queued || queued.Receipt == nil {
		w.t.Fatalf("posting %s = %d %s, %v", exchange, code, raw, err)
	}
	return *queued.Receipt
}

func (w *servicesWorld) outcome(receipt inbox.Receipt) conversation.ReceiptStatus {
	w.t.Helper()
	req, err := http.NewRequestWithContext(w.t.Context(), http.MethodGet, "http://"+w.hooks+"/hooks/kern/receipts/"+receipt.ID, nil)
	if err != nil {
		w.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+w.tokens["kern"])
	code, raw := w.do(req)
	var out conversation.ReceiptStatus
	if err := json.Unmarshal([]byte(raw), &out); err != nil || code != http.StatusOK {
		w.t.Fatalf("receipt lookup = %d %s, %v", code, raw, err)
	}
	return out
}

func (w *servicesWorld) inSession(call string, args any) (int, []byte, error) {
	body, err := json.Marshal(args)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(w.t.Context(), http.MethodPost, "http://"+w.apiAddr+"/v1/"+call, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(api.PrincipalHeader, "kyle")
	req.Header.Set(api.AuthorizationHeader, "Bearer "+w.tokens["kyle"])
	req.Header.Set(api.AgentHeader, "kern")
	req.Header.Set(api.AgentTokenHeader, w.tokens["kern"])
	req.Header.Set(api.SessionHeader, "session-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func (w *servicesWorld) startSession() {
	w.t.Helper()
	started := time.Now().UTC().Add(-time.Minute)
	code, body := w.post("sessions", w.tokens["kern"], map[string]any{"on_behalf_of": "kyle", "session": "session-1", "kind": connector.KindAgentSession,
		"phase": "start", "started_at": started, "time": started})
	if code != http.StatusAccepted {
		w.t.Fatalf("starting a session = %d %s", code, body)
	}
}

func (w *servicesWorld) authoritativeSession() {
	w.t.Helper()
	waitUntil(w.t, "the session being readable", time.Minute, w.stderr, func() string {
		code, raw, err := w.inSession("get_bundle", map[string]string{"scope": memoryScope})
		if err != nil || code != http.StatusOK {
			return fmt.Sprintf("%d %s %v", code, raw, err)
		}
		return ""
	})
}

func (w *servicesWorld) watchFrom(ctx context.Context, cursor string) (int, api.Watched, []byte, error) {
	args := map[string]any{"scope": memoryScope}
	if cursor != "" {
		args["after"] = cursor
	}
	resp, err := http.DefaultClient.Do(w.requestAs(ctx, "kyle", "", false, "watch", args))
	if err != nil {
		return 0, api.Watched{}, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	var out api.Watched
	if resp.StatusCode == http.StatusOK && err == nil {
		err = json.Unmarshal(raw, &out)
	}
	return resp.StatusCode, out, raw, err
}

type databaseUse struct {
	Operations, Connections, Opened, Closed, Writes, Bytes uint64
	Live                                                   int64
	Reasons                                                map[db.WakeReason]db.OperationCounts
	ProxyLive, ProxyOpened, ProxyBytes                     int64
}

func (w *servicesWorld) databaseUse(name string) databaseUse {
	w.t.Helper()
	code, raw, err := w.probe(name, "/readyz")
	if err != nil || code != http.StatusOK {
		w.t.Fatalf("%s readiness = %d %s, %v", name, code, raw, err)
	}
	var body struct {
		Activity db.ActivitySnapshot `json:"database"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		w.t.Fatal(err)
	}
	p := w.postgres[name]
	a := body.Activity
	use := databaseUse{Live: a.Live, Opened: a.Opened, Closed: a.Closed, Writes: a.Writes, Bytes: a.Bytes, Reasons: a.Reasons,
		ProxyLive: p.live.Load(), ProxyOpened: p.opened.Load(), ProxyBytes: p.client.Load()}
	for _, counts := range a.Reasons {
		raw, _ := json.Marshal(counts)
		var fields map[string]uint64
		if json.Unmarshal(raw, &fields) == nil {
			for _, n := range fields {
				use.Operations += n
			}
		}
	}
	return use
}

func (w *servicesWorld) keepEvidence(name string, value any) {
	w.t.Helper()
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Logf("EVIDENCE %s: %s", name, raw)
	if w.evidence != "" {
		if err := os.WriteFile(filepath.Join(w.evidence, name+".json"), append(raw, '\n'), 0o644); err != nil {
			w.t.Fatal(err)
		}
	}
}

func TestSeparateServicesPublishAcceptedWorkAndReattach(t *testing.T) {
	t.Parallel()
	clock := newWallStepClock()
	w := newServicesWorld(t, clock)
	w.start(fourServices...)

	for _, p := range w.postgres {
		p.refuse(true)
	}
	first := []inbox.Receipt{
		w.say("x0", "I decided the platform team owns the shared cache, codename "+deletedWord+".", 0),
		w.say("x1", "I booked the March flight to Lisbon.", 1),
	}
	again := w.say("x0", "I decided the platform team owns the shared cache, codename "+deletedWord+".", 0)
	if again != first[0] {
		t.Fatalf("retried message received %+v, want the original %+v", again, first[0])
	}
	for _, name := range fourServices {
		if code, _, err := w.probe(name, "/healthz"); err != nil || code != http.StatusOK {
			t.Fatalf("%s liveness during the outage = %d, %v", name, code, err)
		}
	}
	waitUntil(t, "a window deferred by the outage", time.Minute, w.stderr, func() string {
		status := w.status()
		if status.State == "blocked" && status.Window.Stage == "ingest" {
			return ""
		}
		w.admit(clock.advance)
		return fmt.Sprintf("%s %s", status.State, status.Window.Stage)
	})
	outage := w.status()
	if outage.LastSuccessful.Generation != 0 || outage.Backlog.Pending != 2 || len(w.stub.counts()) != 0 || w.countEvents("kern") != 0 {
		t.Fatalf("outage window = %+v, model calls %v", outage, w.stub.counts())
	}

	for _, p := range w.postgres {
		p.refuse(false)
	}
	late := w.say("x2", "I booked another flight to Lisbon.", 2)
	var seen sync.Map
	w.stub.watch(func(tool string) bool {
		if _, loaded := seen.LoadOrStore(tool, struct{}{}); !loaded {
			var events, stances int
			if err := w.pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM l0_events WHERE source='kern'), (SELECT count(*) FROM l2_stances)`).Scan(&events, &stances); err != nil {
				t.Errorf("%s: %v", tool, err)
			}
			status, err := window.ReadStatus(context.Background(), w.backend, time.Now())
			if err != nil || events != len(first) || status.LastSuccessful.Generation != 0 || status.Backlog.Pending != 1 {
				t.Errorf("%s began over %d committed events, %d stances, generation %d, backlog %d: %v", tool, events, stances, status.LastSuccessful.Generation, status.Backlog.Pending, err)
			}
			t.Logf("EVIDENCE: %s began in stage %s after the fixed batch of %d committed; the later message stayed pending", tool, status.Window.Stage, events)
		}
		return true
	})
	published := w.publish(clock.advance, 0, 3*time.Minute)
	w.stub.watch(nil)
	for _, tool := range []string{"conversation_topics", "l2_assertions"} {
		if _, ok := seen.Load(tool); !ok {
			t.Errorf("the first window never called %s", tool)
		}
	}
	if published.Window.ID != outage.Window.ID || published.Window.Cutoff != outage.Window.Cutoff {
		t.Fatalf("recovered window %s through %d, want %s through %d", published.Window.ID, published.Window.Cutoff, outage.Window.ID, outage.Window.Cutoff)
	}
	for _, receipt := range first {
		if out := w.outcome(receipt); out.Status != inbox.Committed || out.Code != "stored" {
			t.Fatalf("published receipt = %+v", out)
		}
	}
	if out := w.outcome(late); out.Status != inbox.Pending {
		t.Fatalf("receipt after the cutoff = %+v", out)
	}
	code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope})
	if code != http.StatusOK || !strings.Contains(string(body), "codename "+deletedWord) {
		t.Fatalf("owner's bundle = %d %s", code, body)
	}
	if code, body := w.callAs("ann", "", false, "get_bundle", map[string]string{"scope": memoryScope}); code != http.StatusOK || strings.Contains(string(body), deletedWord) {
		t.Fatalf("another person's bundle = %d %s", code, body)
	}

	status, opened, raw, err := w.watchFrom(t.Context(), "")
	if err != nil || status != http.StatusOK || opened.Cursor == "" {
		t.Fatalf("opening a watch = %d %s, %v", status, raw, err)
	}
	type watched struct {
		status int
		out    api.Watched
		raw    []byte
		err    error
	}
	update := make(chan watched, 1)
	go func() {
		cursor := opened.Cursor
		for {
			var got watched
			got.status, got.out, got.raw, got.err = w.watchFrom(t.Context(), cursor)
			if got.err == nil && temporaryAuthorizationDenial(got.status, got.raw) {
				time.Sleep(e2ePollEvery)
				continue
			}
			if got.err == nil && got.status == http.StatusOK && len(got.out.Notifications) == 0 && t.Context().Err() == nil {
				cursor = got.out.Cursor
				continue
			}
			update <- got
			return
		}
	}()
	second := w.publish(clock.advance, published.Generation, 3*time.Minute)
	got := <-update
	if got.err != nil || got.status != http.StatusOK || len(got.out.Notifications) == 0 || got.out.Freshness.Generation != second.Generation {
		t.Fatalf("watch across the second generation = %d %s, %v", got.status, got.raw, got.err)
	}
	if out := w.outcome(late); out.Status != inbox.Committed || out.Code != "stored" {
		t.Fatalf("second window's receipt = %+v", out)
	}

	w.stop("api", "assert-worker", "distiller", "connectors")
	w.start(fourServices...)
	for _, name := range fourServices {
		w.ready(name, "/readyz")
	}
	if restarted := w.status(); restarted.LastSuccessful != second.LastSuccessful || restarted.Backlog.Pending != 0 {
		t.Fatalf("reattached status = %+v, want generation %+v", restarted, second.LastSuccessful)
	}
	if reposted := w.say("x0", "I decided the platform team owns the shared cache, codename "+deletedWord+".", 0); reposted != first[0] {
		t.Fatalf("receipt after reattachment = %+v, want %+v", reposted, first[0])
	}
	if code, reread := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}); code != http.StatusOK || !strings.Contains(string(reread), deletedWord) {
		t.Fatalf("bundle after reattachment = %d %s", code, reread)
	}
	if status, resumed, raw, err := w.watchFrom(t.Context(), opened.Cursor); err != nil || status != http.StatusOK || len(resumed.Notifications) == 0 {
		t.Fatalf("resumed watch after reattachment = %d %s, %v", status, raw, err)
	}
	if n := w.countEvents("kern"); n != 3 {
		t.Fatalf("the source holds %d events, want 3", n)
	}
}

func quietFor() time.Duration {
	if raw := os.Getenv("HEARSAY_E2E_QUIET"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			return d
		}
	}
	return time.Minute
}

func TestSeparateServicesLeavePostgresIdle(t *testing.T) {
	t.Parallel()
	clock := newWallStepClock()
	w := newServicesWorld(t, clock, withRoutineSources(t))
	w.start(fourServices...)
	w.say("x0", "I decided the platform team owns the shared cache, codename "+deletedWord+".", 0)
	w.startSession()
	arrivals := w.routineArrivals()
	for _, arrival := range arrivals {
		if err := arrival.send(t.Context(), 0); err != nil {
			t.Fatalf("%s: %v", arrival.name, err)
		}
	}
	published := w.publish(clock.advance, 0, 3*time.Minute)
	w.authoritativeSession()
	code, raw, err := w.inSession("get_bundle", map[string]string{"scope": memoryScope})
	if err != nil || code != http.StatusOK {
		t.Fatalf("bundle = %d %s, %v", code, raw, err)
	}
	var handle, event, topic string
	if err := w.pool.QueryRow(t.Context(), `SELECT id, l0_refs[1], (SELECT topic_id FROM l2_stances WHERE NOT withdrawn LIMIT 1) FROM l1_docs WHERE source='kern' LIMIT 1`).Scan(&handle, &event, &topic); err != nil {
		t.Fatal(err)
	}
	reads := []struct {
		call string
		args map[string]string
	}{{"get_bundle", map[string]string{"scope": memoryScope}}, {"get_l1", map[string]string{"id": handle}},
		{"get_l0", map[string]string{"id": event}}, {"stance_history", map[string]string{"topic": topic}}}
	for _, read := range reads {
		for range 2 {
			if code, raw, err := w.inSession(read.call, read.args); err != nil || code != http.StatusOK {
				t.Fatalf("warming %s = %d %s, %v", read.call, code, raw, err)
			}
		}
	}
	_, opened, raw, err := w.watchFrom(t.Context(), "")
	if err != nil || opened.Cursor == "" {
		t.Fatalf("opening a watch = %s, %v", raw, err)
	}
	w.pool.Reset()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var load sync.WaitGroup
	var mu sync.Mutex
	var processing atomic.Bool
	done := map[string]int{}
	count := func(name string, err error) {
		mu.Lock()
		defer mu.Unlock()
		if err != nil && ctx.Err() == nil {
			t.Errorf("%s: %v", name, err)
			return
		}
		done[name]++
	}
	every := func(interval time.Duration, name string, act func() error) {
		load.Add(1)
		go func() {
			defer load.Done()
			tick := time.NewTicker(interval)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					count(name, act())
				}
			}
		}()
	}
	var seq int
	every(time.Second, "ingested", func() error {
		seq++
		body, _ := json.Marshal(message(fmt.Sprintf("q%d", seq), fmt.Sprintf("Quiet note %d.", seq), 10))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+w.hooks+"/hooks/kern", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+w.tokens["kern"])
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusAccepted {
			return fmt.Errorf("status %d", resp.StatusCode)
		}
		return nil
	})
	for _, arrival := range arrivals {
		n := 0
		every(time.Second, arrival.name, func() error {
			n++
			err := arrival.send(ctx, n)
			if err == nil {
				count("ingested", nil)
			}
			return err
		})
	}
	for _, name := range fourServices {
		for _, path := range []string{"/healthz", "/readyz"} {
			every(2*time.Second, "probe", func() error {
				code, body, err := w.probe(name, path)
				if err == nil && code != http.StatusOK {
					err = fmt.Errorf("%s%s = %d %s", name, path, code, body)
				}
				return err
			})
		}
	}
	for _, read := range reads {
		every(500*time.Millisecond, read.call, func() error {
			code, body, err := w.inSession(read.call, read.args)
			if err == nil && code != http.StatusOK && !(processing.Load() && temporaryAuthorizationDenial(code, body)) {
				err = fmt.Errorf("%d %s", code, body)
			}
			return err
		})
	}
	for range 3 {
		load.Add(1)
		go func() {
			defer load.Done()
			for ctx.Err() == nil {
				status, out, raw, err := w.watchFrom(ctx, opened.Cursor)
				if processing.Load() && err == nil {
					if len(out.Notifications) != 0 {
						count("delivered", nil)
						return
					}
					if temporaryAuthorizationDenial(status, raw) {
						time.Sleep(e2ePollEvery)
						continue
					}
				}
				if err == nil && (status != http.StatusOK || len(out.Notifications) != 0) {
					err = fmt.Errorf("%d %s", status, raw)
				}
				count("watch", err)
			}
		}()
	}

	cleanup := time.Now()
	waitUntil(t, "every process closing its database connections under load", 90*time.Second, w.stderr, func() string {
		for _, name := range fourServices {
			if use := w.databaseUse(name); use.Live != 0 || use.ProxyLive != 0 {
				return fmt.Sprintf("%s holds %d (%d carried)", name, use.Live, use.ProxyLive)
			}
		}
		return ""
	})
	settled := time.Since(cleanup)
	snapshot := func() map[string]databaseUse {
		out := map[string]databaseUse{}
		for _, name := range fourServices {
			out[name] = w.databaseUse(name)
		}
		return out
	}
	before := snapshot()
	counts := func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := map[string]int{}
		for k, v := range done {
			out[k] = v
		}
		return out
	}
	began, loadBefore, backlogBefore := time.Now(), counts(), w.status().Backlog
	var highWater int64
	for time.Since(began) < quietFor() {
		for _, name := range fourServices {
			highWater = max(highWater, w.postgres[name].live.Load())
		}
		time.Sleep(100 * time.Millisecond)
	}
	measured := time.Since(began)
	after, loadAfter, status := snapshot(), counts(), w.status()
	var server int
	if err := w.pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid <> pg_backend_pid()`).Scan(&server); err != nil || server != 0 {
		t.Errorf("Postgres reports %d other backends, %v", server, err)
	}
	processing.Store(true)
	resumed := w.publish(clock.advance, published.Generation, 4*time.Minute)
	waitUntil(t, "the idle watches being notified of the published window", time.Minute, w.stderr, func() string {
		if n := counts()["delivered"]; n != 3 {
			return fmt.Sprintf("%d of 3 watches", n)
		}
		return ""
	})
	cancel()
	load.Wait()

	for _, name := range fourServices {
		b, a := before[name], after[name]
		if a.Operations != b.Operations || a.Opened != b.Opened || a.Writes != b.Writes || a.Bytes != b.Bytes || a.Live != 0 ||
			a.ProxyOpened != b.ProxyOpened || a.ProxyBytes != b.ProxyBytes || a.ProxyLive != 0 {
			t.Errorf("%s used Postgres while quiet: %+v then %+v", name, b, a)
		}
	}
	if highWater != 0 {
		t.Errorf("a process held %d connections while quiet", highWater)
	}
	delta := map[string]int{}
	for k, v := range loadAfter {
		delta[k] = v - loadBefore[k]
	}
	expected := []string{"ingested", "probe", "get_bundle", "get_l1", "get_l0", "stance_history", "watch"}
	for _, arrival := range arrivals {
		expected = append(expected, arrival.name)
	}
	for _, name := range expected {
		if delta[name] == 0 {
			t.Errorf("no %s completed while quiet: %v", name, delta)
		}
	}
	accepted := status.Backlog.Pending - backlogBefore.Pending
	audited := accepted - delta["ingested"]
	if want := delta["get_bundle"] + delta["get_l1"] + delta["get_l0"] + delta["stance_history"]; audited < want-16 || audited > want+16 {
		t.Errorf("%d audits retained for %d audited reads", audited, want)
	}
	if status.LastSuccessful.Generation != published.Generation {
		t.Errorf("a window ran during the quiet interval: %+v", status.LastSuccessful)
	}
	w.keepEvidence("quiet", map[string]any{
		"cleanup_seconds": settled.Seconds(), "measured_seconds": measured.Seconds(), "load": delta,
		"postgres_server_backends": server, "connection_high_water": highWater,
		"database_before": before, "database_after": after, "backlog_pending": status.Backlog.Pending,
		"oldest_pending_seconds": status.OldestPendingAge.Seconds(), "generation_age_seconds": status.GenerationAge.Seconds()})

	if !slices.ContainsFunc(resumed.Stages, func(s window.StageTiming) bool { return s.Duration > 0 }) {
		t.Errorf("completed window reports no stage durations: %+v", resumed.Stages)
	}
	var audits int
	if err := w.pool.QueryRow(t.Context(), `SELECT count(*) FROM l0_events WHERE source='hearsay' AND kind=$1`, connector.KindAudit).Scan(&audits); err != nil || audits == 0 {
		t.Errorf("the resumed window stored %d audits, %v", audits, err)
	}
	woke := snapshot()
	w.keepEvidence("quiet-resumed", map[string]any{"stages": resumed.Stages, "overrun": resumed.EndedOverrun, "database": woke, "audits": audits, "backlog": resumed.Backlog})
}
