//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

const codeHook = "e2e-code-webhook-secret"

func withRoutineSources(t *testing.T) func(string) string {
	t.Helper()
	code := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/repos/acme/api") {
			_, _ = io.WriteString(w, `{"full_name":"acme/api","private":false,"default_branch":"main"}`)
			return
		}
		if strings.Contains(r.URL.Path, "/branches/") {
			_, _ = io.WriteString(w, `{"commit":{"sha":"`+strings.Repeat("a", 40)+`"}}`)
			return
		}
		_, _ = io.WriteString(w, `[]`)
	}))
	t.Cleanup(code.Close)
	return func(text string) string {
		text = strings.Replace(text, "    type: agent\n    containers: [kern]\n", "    type: agent\n    containers: [kern, scout]\n", 1)
		return strings.Replace(text, "sources:\n", `sources:
  - id: code
    type: github
    containers: [acme/api]
    settings:
      api_url: `+code.URL+`
    secrets:
      token: HEARSAY_E2E_CODE_TOKEN
      webhook_secret: HEARSAY_E2E_CODE_HOOK
  - id: factory
    type: work
    containers: ["*"]
`, 1)
	}
}

type arrival struct {
	name string
	send func(ctx context.Context, n int) error
}

func (w *servicesWorld) deliver(ctx context.Context, source, token string, header http.Header, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+w.hooks+"/hooks/"+source, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	if header != nil {
		req.Header = header.Clone()
		sum := hmac.New(sha256.New, []byte(codeHook))
		_, _ = sum.Write(raw)
		req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(sum.Sum(nil)))
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	answer, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("%s answered %d %s", source, resp.StatusCode, answer)
	}
	return nil
}

func (w *servicesWorld) routineArrivals() []arrival {
	created := time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC)
	now := func() string { return time.Now().UTC().Format(time.RFC3339Nano) }
	ticket := func(ctx context.Context, id, text string) error {
		return w.deliver(ctx, "tracker", w.tokens["tracker"], nil, map[string]any{"kind": "ticket", "project": "ENG", "id": id, "title": "Routine " + id, "body": text,
			"author": map[string]any{"id": "u-ann"}, "created_at": created, "updated_at": now()})
	}
	session := func(ctx context.Context, id string, fields map[string]any) error {
		body := map[string]any{"on_behalf_of": "kyle", "session": id, "started_at": created, "time": now()}
		for k, v := range fields {
			body[k] = v
		}
		return w.deliver(ctx, "sessions", w.tokens["kern"], nil, body)
	}
	return []arrival{
		{"ticket created", func(ctx context.Context, n int) error { return ticket(ctx, fmt.Sprintf("R-%d", n), "New.") }},
		{"ticket edited", func(ctx context.Context, n int) error { return ticket(ctx, "ENG-0", fmt.Sprintf("Revision %d.", n)) }},
		{"ticket comment", func(ctx context.Context, n int) error {
			return w.deliver(ctx, "tracker", w.tokens["tracker"], nil, map[string]any{"kind": "comment", "project": "ENG", "ticket": "ENG-0", "id": fmt.Sprint(n), "body": "Noted.",
				"author": map[string]any{"id": "u-ann"}, "created_at": created, "updated_at": now()})
		}},
		{"session started", func(ctx context.Context, n int) error {
			return session(ctx, fmt.Sprintf("routine-%d", n), map[string]any{"kind": "agent_session", "phase": "start"})
		}},
		{"next action", func(ctx context.Context, n int) error {
			return session(ctx, "routine-0", map[string]any{"kind": "next_action", "next": fmt.Sprint(n), "scope": memoryScope, "action": "proceeded"})
		}},
		{"project edited", func(ctx context.Context, n int) error {
			return w.deliver(ctx, "factory", w.tokens["kern"], nil, map[string]any{"kind": "project", "project": "P", "name": "Project", "description": fmt.Sprintf("Revision %d.", n),
				"repos": []map[string]string{{"source": "tracker", "project": "ENG"}}, "created_at": created, "updated_at": now()})
		}},
		{"project update", func(ctx context.Context, n int) error {
			return w.deliver(ctx, "factory", w.tokens["kern"], nil, map[string]any{"kind": "update", "project": "P", "update": fmt.Sprint(n), "text": "Moved.", "created_at": now()})
		}},
		{"repository issue", func(ctx context.Context, n int) error {
			header := http.Header{}
			header.Set("X-GitHub-Event", "issues")
			header.Set("X-GitHub-Delivery", fmt.Sprintf("delivery-%d", n))
			return w.deliver(ctx, "code", "", header, map[string]any{"action": "edited", "repository": map[string]any{"full_name": "acme/api", "private": false},
				"issue": map[string]any{"number": n%3 + 1, "title": "Issue", "body": fmt.Sprintf("Revision %d.", n), "state": "open", "user": map[string]any{"login": "ann", "node_id": "U1", "type": "User"},
					"created_at": created, "updated_at": time.Now().UTC().Truncate(time.Second), "html_url": "https://github.com/acme/api/issues/1"}})
		}},
	}
}

// TestSeparateServicesRestrictAccessAmongRoutineEvents keeps ordinary events
// arriving while access is restricted, and proves the restriction alone decides
// what is served: reads and watches succeed up to it, are refused from its
// acceptance through partition and restart, and succeed again once a window has
// verified it, without what it removed.
func TestSeparateServicesRestrictAccessAmongRoutineEvents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		restrict func(w *servicesWorld) error
	}{
		{"ticket narrowed", func(w *servicesWorld) error {
			return w.deliver(w.t.Context(), "tracker", w.tokens["tracker"], nil, map[string]any{"kind": "ticket", "project": "ENG", "id": "ENG-1", "title": sharedTopic, "body": "Proposal " + ticketWord + ".",
				"author": map[string]any{"id": "u-ann"}, "created_at": "2026-11-19T10:00:00Z", "updated_at": time.Now().UTC().Format(time.RFC3339Nano),
				"acl": []map[string]string{{"kind": "identity", "native_id": "u-ann"}}})
		}},
		{"ticket deleted", func(w *servicesWorld) error { w.ticket(map[string]any{"deleted": true}); return nil }},
		{"session taken by another agent", func(w *servicesWorld) error {
			return w.deliver(w.t.Context(), "sessions", w.tokens["scout"], nil, map[string]any{"on_behalf_of": "ann", "session": "session-1", "kind": "agent_turn", "turn": "taken", "text": "Mine.",
				"started_at": time.Now().UTC().Add(-time.Minute), "time": time.Now().UTC()})
		}},
		{"repository made private", func(w *servicesWorld) error {
			header := http.Header{}
			header.Set("X-GitHub-Event", "issues")
			header.Set("X-GitHub-Delivery", "private")
			return w.deliver(w.t.Context(), "code", "", header, map[string]any{"action": "edited", "repository": map[string]any{"full_name": "acme/api", "private": true},
				"issue": map[string]any{"number": 1, "title": "Issue", "state": "open", "user": map[string]any{"login": "ann", "node_id": "U1"},
					"created_at": "2026-11-19T10:00:00Z", "updated_at": time.Now().UTC().Truncate(time.Second)}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clock := newWallStepClock()
			w := newServicesWorld(t, clock, withRoutineSources(t))
			w.start(fourServices...)
			w.say("x0", decided, 0)
			w.publishTicket(nil)
			w.startSession()
			arrivals := w.routineArrivals()
			for _, arrival := range arrivals {
				if err := arrival.send(t.Context(), 0); err != nil {
					t.Fatalf("%s: %v", arrival.name, err)
				}
			}
			published := w.publish(clock.advance, 0, 3*time.Minute)
			w.authoritativeSession()
			_, opened, raw, err := w.watchFrom(t.Context(), "")
			if err != nil || opened.Cursor == "" {
				t.Fatalf("opening a watch = %s, %v", raw, err)
			}

			ctx, cancel := context.WithCancel(t.Context())
			var sending sync.WaitGroup
			var sent atomic.Int64
			var restarting atomic.Bool
			for _, arrival := range arrivals {
				sending.Add(1)
				go func() {
					defer sending.Done()
					for n := 1; ctx.Err() == nil; n++ {
						err := arrival.send(ctx, n)
						switch {
						case err == nil:
							sent.Add(1)
						case ctx.Err() == nil && !restarting.Load():
							t.Errorf("%s: %v", arrival.name, err)
						}
						select {
						case <-ctx.Done():
						case <-time.After(time.Second):
						}
					}
				}()
			}
			defer sending.Wait()
			defer cancel()

			read := func() (int, []byte) {
				code, body, err := w.inSession("get_bundle", map[string]string{"scope": memoryScope})
				if err != nil {
					t.Fatal(err)
				}
				return code, body
			}
			for before := sent.Load(); sent.Load() < before+int64(4*len(arrivals)); time.Sleep(50 * time.Millisecond) {
				if code, body := read(); code != http.StatusOK {
					t.Fatalf("reading among routine events = %d %s", code, body)
				}
			}
			if code, body := w.post("tracker", "wrong", map[string]any{"kind": "ticket", "deleted": true}); code != http.StatusUnauthorized {
				t.Fatalf("unauthenticated event = %d %s", code, body)
			}
			if code, body := w.post("tracker", w.tokens["tracker"], map[string]any{"kind": "ticket", "project": "ENG", "id": "ENG-1", "acl": []string{}, "deleted": false}); code != http.StatusBadRequest {
				t.Fatalf("malformed event = %d %s", code, body)
			}
			code, quiet, raw, err := w.watchFrom(t.Context(), opened.Cursor)
			if err != nil || code != http.StatusOK || len(quiet.Notifications) != 0 || quiet.Cursor != opened.Cursor {
				t.Fatalf("watching among routine events = %d %s, %v", code, raw, err)
			}
			if code, body := read(); code != http.StatusOK {
				t.Fatalf("reading after refused events = %d %s", code, body)
			}

			if err := tc.restrict(w); err != nil {
				t.Fatal(err)
			}
			refused := func(phase string) {
				t.Helper()
				for range 5 {
					if code, body := w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope}); code == http.StatusOK {
						t.Errorf("%s: bundle = %d %s", phase, code, body)
					}
					if code, _, raw, err := w.watchFrom(t.Context(), opened.Cursor); err != nil || code == http.StatusOK {
						t.Errorf("%s: watch = %d %s, %v", phase, code, raw, err)
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
			refused("restriction accepted")
			var during []inbox.Receipt
			if tc.name == "ticket deleted" {
				executed := func() (total int64) {
					for _, name := range fourServices {
						total += w.postgres[name].executed.Load()
					}
					return total
				}
				before, from := executed(), sent.Load()
				during = append(during, w.say("d0", "I moved the planning review to Thursday.", 5))
				w.publishTicket(nil)
				if err := w.deliver(t.Context(), "tracker", w.tokens["tracker"], nil, map[string]any{"kind": "ticket", "project": "ENG", "id": "R-1", "deleted": true, "updated_at": time.Now().UTC()}); err != nil {
					t.Fatalf("second removal during the first: %v", err)
				}
				for sent.Load() < from+int64(2*len(arrivals)) {
					time.Sleep(50 * time.Millisecond)
				}
				if after := executed(); after != before {
					t.Errorf("accepting during a pending deletion used Postgres %d times", after-before)
				}
				for _, receipt := range during {
					if out := w.outcome(receipt); out.Status != inbox.Pending {
						t.Errorf("receipt during the pending deletion = %+v", out)
					}
				}
			}
			w.private["api"].set(func(p *privateProxy) { p.sever = true })
			refused("reader partitioned")
			w.private["api"].set(func(p *privateProxy) { p.sever = false })
			waitUntil(t, "the reader reporting every ended reservation", 30*time.Second, w.stderr, func() string {
				if held := w.status().Security.Reservations; held != 0 {
					return fmt.Sprintf("%d reservations", held)
				}
				return ""
			})
			restarting.Store(true)
			w.kill("api", "connectors")
			w.start("connectors", "api")
			restarting.Store(false)
			refused("processes restarted")

			sessionless := func() (int, []byte) {
				return w.callAs("kyle", "kern", false, "get_bundle", map[string]string{"scope": memoryScope})
			}
			waitUntil(t, "reading again after a verified window", 4*time.Minute, w.stderr, func() string {
				code, body := sessionless()
				if code == http.StatusOK {
					return ""
				}
				status := w.status()
				if status.State != "active" {
					clock.advance()
				}
				return fmt.Sprintf("%d %s in %s %s, %d pending, %+v", code, body, status.State, status.Window.Stage, status.Backlog.Pending, status.Security)
			})
			if verified := w.status(); verified.Window.ID == published.Window.ID {
				t.Fatalf("serving resumed without a later window: %+v", verified.Window)
			}
			again := w.publish(clock.advance, published.Generation, 4*time.Minute)
			for before := sent.Load(); sent.Load() < before+int64(2*len(arrivals)); time.Sleep(50 * time.Millisecond) {
				if code, body := sessionless(); code != http.StatusOK {
					t.Fatalf("reading among routine events after generation %d = %d %s", again.Generation, code, body)
				}
			}
			for _, receipt := range during {
				if out := w.outcome(receipt); out.Status != inbox.Committed || out.Code != "stored" {
					t.Errorf("receipt accepted during the deletion = %+v", out)
				}
			}
			code, body := read()
			if want := map[bool]int{true: http.StatusNotFound, false: http.StatusOK}[tc.name == "session taken by another agent"]; code != want {
				t.Fatalf("reading in the original session = %d %s, want %d", code, body, want)
			}
			if tc.name == "ticket narrowed" || tc.name == "ticket deleted" {
				if code, body := w.callAs("kyle", "kern", false, "search", map[string]string{"scope": memoryScope, "query": ticketWord}); code == http.StatusOK && strings.Contains(string(body), ticketWord) {
					t.Fatalf("search served the restricted ticket: %s", body)
				}
			}
		})
	}
}
