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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/inbox"
)

const decided = "I decided the platform team owns the shared cache, codename " + deletedWord + "."

func (w *servicesWorld) crashNow(name string) func() {
	w.t.Helper()
	c := w.children[name]
	return func() { _ = c.end(os.Kill) }
}

func (w *servicesWorld) awaitCrash(crashed <-chan struct{}, name string, advance func()) {
	w.t.Helper()
	deadline := time.After(time.Minute)
	for {
		select {
		case <-crashed:
			w.kill(name)
			return
		case <-deadline:
			w.t.Fatalf("%s never reached its crash: %+v\n%s", name, w.status(), w.stderr.String())
		case <-time.After(e2ePollEvery):
			w.admit(advance)
		}
	}
}

func writes(body []byte, parts ...string) bool {
	var request struct {
		Operation string      `json:"operation"`
		Batch     inbox.Batch `json:"batch"`
	}
	if json.Unmarshal(body, &request) != nil || request.Operation != "accept" {
		return false
	}
	var changes bytes.Buffer
	for _, c := range request.Batch.Changes {
		if !c.CheckOnly {
			changes.WriteString(c.Namespace + "/" + c.Key + " ")
			changes.Write(c.Data)
		}
	}
	for _, part := range parts {
		if !strings.Contains(changes.String(), part) {
			return false
		}
	}
	return true
}

func TestSeparateServicesRecoverFromCrashes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		source bool
		crash  func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt
	}{
		{name: "after durable acceptance, before its response", crash: func(t *testing.T, w *servicesWorld, _ func()) *inbox.Receipt {
			kill := w.crashNow("connectors")
			front := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+w.hooks+r.URL.Path, r.Body)
				if err == nil {
					req.Header = r.Header.Clone()
					var resp *http.Response
					if resp, err = http.DefaultClient.Do(req); err == nil {
						_ = resp.Body.Close()
					}
				}
				if err != nil {
					t.Error(err)
				}
				kill()
				panic(http.ErrAbortHandler)
			}))
			defer front.Close()
			raw, _ := json.Marshal(message("x0", decided, 0))
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, front.URL+"/hooks/kern", bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+w.tokens["kern"])
			req.Header.Set("Idempotency-Key", "x0")
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_ = resp.Body.Close()
				t.Fatal("the sender received the lost response")
			}
			w.kill("connectors")
			w.start("connectors")
			if pending := w.status().Backlog.Pending; pending != 1 {
				t.Fatalf("restart retained %d accepted messages, want 1", pending)
			}
			receipt := w.say("x0", decided, 0)
			if pending := w.status().Backlog.Pending; pending != 1 {
				t.Fatalf("the sender's retry left %d accepted messages, want 1", pending)
			}
			return &receipt
		}},
		{name: "after the batch commit, before its local acknowledgement", crash: func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt {
			receipt := w.say("x0", decided, 0)
			kill, crashed := w.crashNow("connectors"), make(chan struct{})
			w.postgres["connectors"].loseNextCommit(func() { kill(); close(crashed) })
			w.awaitCrash(crashed, "connectors", advance)
			if n := w.countEvents("kern"); n != 1 {
				t.Fatalf("the interrupted batch committed %d events, want 1", n)
			}
			w.start("connectors")
			if out := w.outcome(receipt); out.Status == inbox.Committed {
				t.Fatalf("the lost commit acknowledgement reads as %+v", out)
			}
			if counts := w.stub.counts(); len(counts) != 0 {
				t.Fatalf("processing began before the batch was confirmed: %v", counts)
			}
			return &receipt
		}},
		{name: "after a source commit, before its checkpoint", source: true, crash: func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt {
			kill, crashed := w.crashNow("connectors"), make(chan struct{})
			w.postgres["connectors"].loseNextCommit(func() {
				if w.countEvents("vault") == 0 {
					t.Error("the source commit crash preceded its events")
				}
				kill()
				close(crashed)
			})
			w.awaitCrash(crashed, "connectors", advance)
			cursor, err := w.backend.LoadState(t.Context(), "connector.cursor", "vault")
			if err == nil {
				t.Fatalf("the owner answered after its crash: %+v", cursor)
			}
			w.start("connectors")
			return nil
		}},
		{name: "during distillation", crash: func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt {
			return w.crashInModelCall("distiller", "conversation_topics", advance)
		}},
		{name: "during assertion", crash: func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt {
			return w.crashInModelCall("assert-worker", "l2_assertions", advance)
		}},
		{name: "after a stage completed, before its acknowledgement", crash: func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt {
			receipt := w.say("x0", decided, 0)
			kill, crashed := w.crashNow("distiller"), make(chan struct{})
			var once atomic.Bool
			w.private["distiller"].set(func(p *privateProxy) {
				p.lose = func(body []byte) bool {
					if !writes(body, "stage_completions/") || !once.CompareAndSwap(false, true) {
						return false
					}
					kill()
					close(crashed)
					return true
				}
			})
			w.awaitCrash(crashed, "distiller", advance)
			w.start("distiller")
			return &receipt
		}},
		{name: "during projection publication", crash: func(t *testing.T, w *servicesWorld, advance func()) *inbox.Receipt {
			receipt := w.say("x0", decided, 0)
			kill, crashed := w.crashNow("connectors"), make(chan struct{})
			var once atomic.Bool
			w.private["api"].set(func(p *privateProxy) {
				p.hold = func(_ context.Context, body []byte) {
					if writes(body, "stage_completions/", "api-reads") && once.CompareAndSwap(false, true) {
						kill()
						close(crashed)
					}
				}
			})
			w.awaitCrash(crashed, "connectors", advance)
			w.start("connectors")
			return &receipt
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clock := newWallStepClock()
			w := newServicesWorld(t, clock)
			w.stageTimeout = 25 * time.Second
			if tc.source {
				w.addVault()
			}
			w.start(fourServices...)
			receipt := tc.crash(t, w, clock.advance)
			crashed := w.status()
			if crashed.LastSuccessful.Generation != 0 {
				t.Fatalf("the interrupted window published generation %d", crashed.LastSuccessful.Generation)
			}
			published := w.publish(clock.advance, 0, 3*time.Minute)
			if tc.source {
				published = w.publish(clock.advance, published.Generation, 3*time.Minute)
			}
			if (!tc.source && published.Generation != 1) || published.Backlog.Handoff || published.Backlog.Reservations != 0 || published.Security.Reservations != 0 || len(published.Security.Fences) != 0 {
				t.Fatalf("recovered window = %+v", published)
			}
			source, want := "kern", 1
			if tc.source {
				source = "vault"
			}
			if n := w.countEvents(source); n != want {
				t.Fatalf("%s holds %d events, want %d", source, n, want)
			}
			if receipt != nil {
				if out := w.outcome(*receipt); out.Status != inbox.Committed || out.Code != "stored" {
					t.Fatalf("recovered receipt = %+v", out)
				}
				var docs, stances int
				if err := w.pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM l1_docs WHERE source='kern'), (SELECT count(*) FROM l2_stances WHERE NOT withdrawn)`).Scan(&docs, &stances); err != nil || docs != 1 || stances != 1 {
					t.Fatalf("recovered work left %d documents and %d stances, %v", docs, stances, err)
				}
				code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope})
				if code != http.StatusOK || !strings.Contains(string(body), deletedWord) {
					t.Fatalf("bundle after recovery = %d %s", code, body)
				}
				return
			}
			if cursor, err := w.backend.LoadState(t.Context(), "connector.cursor", "vault"); err != nil || cursor.Version == 0 {
				t.Fatalf("recovered checkpoint = %+v, %v", cursor, err)
			}
		})
	}
}

func (w *servicesWorld) addVault() {
	w.t.Helper()
	root := w.t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "Notes"), 0o755); err != nil {
		w.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "Notes", "lock.md"), []byte("# Lock\nThe lock lives in the worker.\n"), 0o600); err != nil {
		w.t.Fatal(err)
	}
	path := filepath.Join(w.dir, "hearsay.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		w.t.Fatal(err)
	}
	text := strings.Replace(string(raw), "sources:\n", "sources:\n  - id: vault\n    type: obsidian\n    containers: [Notes]\n    settings:\n      root: "+root+
		"\n      owner: {source: people, kind: user, native_id: owner-1}\n      public: true\n", 1)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		w.t.Fatal(err)
	}
	w.backend = w.client(w.dir)
}

func (w *servicesWorld) crashInModelCall(service, tool string, advance func()) *inbox.Receipt {
	w.t.Helper()
	receipt := w.say("x0", decided, 0)
	kill, crashed := w.crashNow(service), make(chan struct{})
	var once atomic.Bool
	w.stub.watch(func(called string) bool {
		if called != tool || !once.CompareAndSwap(false, true) {
			return true
		}
		kill()
		close(crashed)
		return false
	})
	w.awaitCrash(crashed, service, advance)
	w.start(service)
	return &receipt
}

func TestSeparateServicesReportReadCompletionAfterPartition(t *testing.T) {
	t.Parallel()
	clock := newWallStepClock()
	w := newServicesWorld(t, clock)
	w.start(fourServices...)
	w.say("x0", decided, 0)
	published := w.publish(clock.advance, 0, 3*time.Minute)
	lost := make(chan struct{})
	var once atomic.Bool
	w.private["api"].set(func(p *privateProxy) {
		p.lose = func(body []byte) bool {
			if !writes(body, "authorization/authority", `"mutation":`) || !once.CompareAndSwap(false, true) {
				return false
			}
			p.set(func(p *privateProxy) { p.sever = true })
			close(lost)
			return true
		}
	})
	args := map[string]string{"scope": memoryScope}
	code, body := w.callAs("kyle", "kern", false, "get_bundle", args)
	if code == http.StatusOK || strings.Contains(string(body), deletedWord) {
		t.Fatalf("the partitioned read answered %d %s", code, body)
	}
	<-lost
	if code, body := w.callAs("kyle", "kern", false, "get_bundle", args); code != http.StatusServiceUnavailable || strings.Contains(string(body), deletedWord) {
		t.Fatalf("the partitioned API answered %d %s", code, body)
	}
	if held := w.status().Security.Reservations; held == 0 {
		t.Fatal("the lost reservation did not reach durable state")
	}
	w.private["api"].set(func(p *privateProxy) { p.sever, p.lose = false, nil })
	waitUntil(t, "the API reporting its ended reservation", 30*time.Second, w.stderr, func() string {
		if held := w.status().Security.Reservations; held != 0 {
			return fmt.Sprintf("%d reservations", held)
		}
		return ""
	})
	w.say("x1", "I booked the March flight to Lisbon.", 1)
	w.publish(clock.advance, published.Generation, 3*time.Minute)
}

func TestReconfigureMovesSeparateServices(t *testing.T) {
	t.Parallel()
	clock := newWallStepClock()
	w := newServicesWorld(t, clock)
	w.start(fourServices...)
	w.say("x0", decided, 0)
	published := w.publish(clock.advance, 0, 3*time.Minute)
	if code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}); code != http.StatusOK || !strings.Contains(string(body), deletedWord) {
		t.Fatalf("bundle before the change = %d %s", code, body)
	}
	pending := w.say("x1", "I booked the March flight to Lisbon.", 1)
	previous := w.dir
	next := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(previous, "hearsay.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	reduced := strings.Replace(string(raw), "    scopes: [\"*\"]", "    scopes: [\"tracker:tracker:ENG#ENG-1\"]", 1)
	if reduced == string(raw) {
		t.Fatal("the configuration grants no agent every scope")
	}
	if err := os.WriteFile(filepath.Join(next, "hearsay.yaml"), []byte(reduced), 0o600); err != nil {
		t.Fatal(err)
	}
	reconfigure := func(from, to string) (map[string]any, string, error) {
		stdout, stderr, err := w.commandOutput("reconfigure", "--previous-config", from, "--config", to, "--services-stopped", "--database-url", w.database,
			"--data-dir", w.dataDir, "--data-retained", "--deployment", "e2e", "--inbox-outcome-retention", "87600h")
		var out map[string]any
		_ = json.Unmarshal([]byte(stdout), &out)
		return out, stderr, err
	}
	if _, _, err := reconfigure(previous, next); err == nil {
		t.Fatal("reconfigure moved storage a running owner holds")
	}

	reader := w.crashNow("api")
	var once atomic.Bool
	held := make(chan struct{})
	w.private["api"].set(func(p *privateProxy) {
		p.lose = func(body []byte) bool {
			if !writes(body, "authorization/authority", `"mutation":false`) || !once.CompareAndSwap(false, true) {
				return false
			}
			reader()
			close(held)
			return true
		}
	})
	resp, err := http.DefaultClient.Do(w.requestAs(t.Context(), "kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}))
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	<-held
	w.kill("api")
	w.private["api"].set(func(p *privateProxy) { p.lose = nil })
	if status := w.status(); status.Security.Reservations != 1 {
		t.Fatalf("the crashed reader left %+v", status.Security)
	}
	retained := w.status().Backlog.Pending
	w.stop("assert-worker", "distiller", "connectors")

	w.dir = next
	w.backend = w.client(next)
	refused := w.startExpectingRefusal("connectors")
	if !strings.Contains(refused, "mismatch") {
		t.Fatalf("the owner opened storage bound to another configuration: %s", refused)
	}
	result, logs, err := reconfigure(previous, next)
	if err != nil || result["applied"] != true || result["released"] != float64(1) || result["pending"] != float64(retained) {
		t.Fatalf("reconfigure = %v, %v\n%s", result, err, logs)
	}
	if again, _, err := reconfigure(previous, next); err != nil || again["applied"] != false {
		t.Fatalf("repeated reconfigure = %v, %v", again, err)
	}
	w.start("connectors", "distiller", "assert-worker")
	stale := w.dir
	w.dir = previous
	if refused := w.startExpectingRefusal("api"); !strings.Contains(refused, "mismatch") && !strings.Contains(refused, "different") {
		t.Fatalf("an API with the previous configuration started: %s", refused)
	}
	w.dir = stale
	w.start("api")
	if code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}); code == http.StatusOK || strings.Contains(string(body), deletedWord) {
		t.Fatalf("content served before the new configuration was reconciled: %d %s", code, body)
	}
	w.publish(clock.advance, published.Generation, 3*time.Minute)
	if out := w.outcome(pending); out.Status != inbox.Committed || out.Code != "stored" {
		t.Fatalf("retained receipt after the change = %+v", out)
	}
	if reposted := w.say("x1", "I booked the March flight to Lisbon.", 1); reposted != pending {
		t.Fatalf("receipt after the change = %+v, want %+v", reposted, pending)
	}
	if n := w.countEvents("kern"); n != 2 {
		t.Fatalf("the source holds %d events after the change, want 2", n)
	}
	if code, body := w.callAs("kyle", "", false, "get_bundle", map[string]string{"scope": memoryScope}); code != http.StatusOK || !strings.Contains(string(body), deletedWord) {
		t.Fatalf("owner's bundle after the change = %d %s", code, body)
	}
	if code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}); strings.Contains(string(body), deletedWord) {
		t.Fatalf("the reduced agent still reads the scope: %d %s", code, body)
	}

	w.stop("api", "assert-worker", "distiller", "connectors")
	if result, logs, err := reconfigure(next, previous); err != nil || result["applied"] != true {
		t.Fatalf("rolling back = %v, %v\n%s", result, err, logs)
	}
	w.dir = previous
	w.backend = w.client(previous)
	w.start(fourServices...)
	w.publish(clock.advance, published.Generation+1, 3*time.Minute)
	if code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}); code != http.StatusOK || !strings.Contains(string(body), deletedWord) {
		t.Fatalf("bundle after rolling back = %d %s", code, body)
	}
}

func (s *serviceStack) startExpectingRefusal(name string) string {
	s.t.Helper()
	before := len(s.logs[name].String())
	c := s.launch(name, false)
	select {
	case err := <-c.exited:
		if err == nil {
			s.t.Fatalf("%s stopped without refusing to start", name)
		}
	case <-time.After(30 * time.Second):
		_ = c.end(os.Kill)
		<-c.exited
		s.t.Fatalf("%s kept running\n%s", name, s.logs[name].String()[before:])
	}
	return s.logs[name].String()[before:]
}

func (s *serviceStack) authority() authorization.Authority {
	s.t.Helper()
	repo, err := config.Load(s.dir)
	if err != nil {
		s.t.Fatal(err)
	}
	digest, err := repo.SecurityDigest()
	if err != nil {
		s.t.Fatal(err)
	}
	return authorization.Authority{Backend: s.backend, Digest: digest}
}
