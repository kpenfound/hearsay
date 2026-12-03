//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/service/api"
)

const ticketWord = "MARIGOLD"

func (w *servicesWorld) ticket(fields map[string]any) {
	w.t.Helper()
	body := map[string]any{"kind": "ticket", "project": "ENG", "id": "ENG-1", "updated_at": time.Now().UTC().Format(time.RFC3339Nano)}
	for k, v := range fields {
		body[k] = v
	}
	if code, raw := w.post("tracker", w.tokens["tracker"], body); code != http.StatusAccepted {
		w.t.Fatalf("posting the ticket = %d %s", code, raw)
	}
}

func (w *servicesWorld) publishTicket(fields map[string]any) {
	w.t.Helper()
	body := map[string]any{"title": sharedTopic, "body": "Proposal " + ticketWord + ": each service should own its own cache lines. Nobody has agreed to this yet.",
		"author": map[string]any{"id": "u-ann", "handle": "ann", "name": "Ann"}, "created_at": "2026-11-19T10:00:00Z", "updated_at": "2026-11-19T10:00:00Z"}
	for k, v := range fields {
		body[k] = v
	}
	w.ticket(body)
}

// TestSeparateServicesNeverServeRemovedContent removes content, or one reader's access
// to it, while its readers hold warm projections, waiting watches and unreplayed
// audits, then loses the processes.
func TestSeparateServicesNeverServeRemovedContent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, word string
		remove     func(w *servicesWorld, event string)
	}{
		{"owner deletion", deletedWord, func(w *servicesWorld, event string) {
			code, body := w.callAs("kyle", "kern", false, "delete", map[string]any{"event_ids": []string{event}, "idempotency_id": "remove"})
			var deleted api.Deleted
			if code != http.StatusOK || json.Unmarshal(body, &deleted) != nil || !slices.Equal(deleted.Deleted, []string{event}) {
				w.t.Fatalf("delete = %d %s", code, body)
			}
		}},
		{"source deletion", ticketWord, func(w *servicesWorld, _ string) { w.ticket(map[string]any{"deleted": true}) }},
		{"revoked access", ticketWord, func(w *servicesWorld, _ string) {
			w.publishTicket(map[string]any{"updated_at": time.Now().UTC().Format(time.RFC3339Nano), "acl": []map[string]string{{"kind": "identity", "native_id": "u-ann"}}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clock := newWallStepClock()
			w := newServicesWorld(t, clock)
			w.start(fourServices...)
			w.say("x0", decided, 0)
			w.publishTicket(nil)
			w.startSession()
			published := w.publish(clock.advance, 0, 3*time.Minute)
			w.authoritativeSession()

			source := "kern"
			if tc.word == ticketWord {
				source = "tracker"
			}
			var doc, event, kept string
			if err := w.pool.QueryRow(t.Context(), `SELECT id, l0_refs[1], (SELECT id FROM l1_docs WHERE source<>$1 AND source IN ('kern','tracker') LIMIT 1) FROM l1_docs WHERE source=$1`, source).Scan(&doc, &event, &kept); err != nil {
				t.Fatal(err)
			}
			_, opened, raw, err := w.watchFrom(t.Context(), "")
			if err != nil || opened.Cursor == "" {
				t.Fatalf("opening a watch = %s, %v", raw, err)
			}
			reads := []struct {
				call string
				args map[string]string
			}{
				{"get_l0", map[string]string{"id": event}}, {"get_l1", map[string]string{"id": doc}},
				{"get_bundle", map[string]string{"scope": memoryScope}}, {"search", map[string]string{"scope": memoryScope, "query": tc.word}},
			}
			served := false
			for range 2 {
				for _, read := range reads {
					code, body, err := w.inSession(read.call, read.args)
					if err != nil || code != http.StatusOK {
						t.Fatalf("%s before removal = %d %s, %v", read.call, code, body, err)
					}
					served = served || strings.Contains(string(body), tc.word)
				}
			}
			if !served {
				t.Fatal("the content was never served")
			}
			if code, body, err := w.inSession("get_l1", map[string]string{"id": kept}); err != nil || code != http.StatusOK {
				t.Fatalf("unrelated document before removal = %d %s, %v", code, body, err)
			}
			audits := w.status().Backlog.Pending
			if audits == 0 {
				t.Fatal("the warm reads left no audits to replay late")
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var racing sync.WaitGroup
			var mu sync.Mutex
			var removed time.Time
			var early, late, refused int
			race := func(call string, args any) {
				racing.Add(1)
				go func() {
					defer racing.Done()
					for ctx.Err() == nil {
						began := time.Now()
						req := w.requestAs(ctx, "kyle", "kern", false, call, args)
						if call == "watch" {
							req = w.requestAs(ctx, "kyle", "", false, call, args)
						}
						resp, err := http.DefaultClient.Do(req)
						if err != nil {
							time.Sleep(10 * time.Millisecond)
							continue
						}
						body, _ := io.ReadAll(resp.Body)
						_ = resp.Body.Close()
						mu.Lock()
						after := !removed.IsZero() && began.After(removed)
						switch found := strings.Contains(string(body), tc.word); {
						case found && after:
							late++
							t.Errorf("%s begun after removal served removed content: %d", call, resp.StatusCode)
						case found:
							early++
						case resp.StatusCode == http.StatusServiceUnavailable:
							refused++
						}
						mu.Unlock()
					}
				}()
			}
			for _, read := range reads {
				race(read.call, read.args)
			}
			race("watch", map[string]string{"scope": memoryScope, "after": opened.Cursor})
			time.Sleep(500 * time.Millisecond)
			tc.remove(w, event)
			mu.Lock()
			removed = time.Now()
			mu.Unlock()
			time.Sleep(500 * time.Millisecond)

			excluded := func(phase string) {
				t.Helper()
				for _, read := range reads {
					code, body := w.callAs("kyle", "kern", false, read.call, read.args)
					if code == http.StatusOK || strings.Contains(string(body), tc.word) {
						t.Errorf("%s: %s = %d, removed content=%t", phase, read.call, code, strings.Contains(string(body), tc.word))
					}
				}
				if code, _, raw, err := w.watchFrom(t.Context(), opened.Cursor); err != nil || code == http.StatusOK || strings.Contains(string(raw), tc.word) {
					t.Errorf("%s: watch = %d %s, %v", phase, code, raw, err)
				}
			}
			excluded("removal accepted")
			w.private["api"].set(func(p *privateProxy) { p.sever = true })
			excluded("reader partitioned")
			cancel()
			racing.Wait()
			w.private["api"].set(func(p *privateProxy) { p.sever = false })
			waitUntil(t, "the reader reporting every ended reservation", 30*time.Second, w.stderr, func() string {
				if held := w.status().Security.Reservations; held != 0 {
					return fmt.Sprintf("%d reservations", held)
				}
				return ""
			})
			w.kill("api", "connectors")
			w.start("connectors", "api")
			excluded("processes restarted")

			final := w.publish(clock.advance, published.Generation, 3*time.Minute)
			if len(final.Security.Fences) != 0 {
				t.Fatalf("the recovered window left %+v", final.Security)
			}
			for _, read := range reads {
				code, body := w.callAs("kyle", "kern", false, read.call, read.args)
				if strings.Contains(string(body), tc.word) && !(read.call == "search" && code != http.StatusOK) {
					t.Errorf("%s after the rebuild served removed content: %d %s", read.call, code, body)
				}
				if code != http.StatusOK && code != http.StatusNotFound {
					t.Errorf("%s after the rebuild = %d %s", read.call, code, body)
				}
			}
			if code, body := w.callAs("kyle", "kern", false, "get_l1", map[string]string{"id": doc}); code != http.StatusNotFound {
				t.Errorf("the removed document after late audits = %d %s", code, body)
			}
			if code, body := w.callAs("kyle", "", false, "get_bundle", map[string]string{"scope": memoryScope}); code != http.StatusOK {
				t.Errorf("remaining content after the rebuild = %d %s", code, body)
			}
			if tc.name == "revoked access" {
				if code, body := w.callAs("ann", "", false, "get_l1", map[string]string{"id": doc}); code != http.StatusOK || !strings.Contains(string(body), tc.word) {
					t.Errorf("the revoked document for its remaining reader = %d %s", code, body)
				}
			}
			var replayed, leaked int
			if err := w.pool.QueryRow(t.Context(), `SELECT count(*), count(*) FILTER (WHERE payload::text LIKE '%'||$2||'%' OR ($4 AND payload::text LIKE '%'||$3||'%')) FROM l0_events WHERE source='hearsay' AND kind=$1 AND occurred_at < $5`, connector.KindAudit, tc.word, doc, tc.name != "revoked access", removed).Scan(&replayed, &leaked); err != nil || replayed == 0 || leaked != 0 {
				t.Errorf("late replay stored %d audits, %d naming removed content, %v", replayed, leaked, err)
			}
			t.Logf("EVIDENCE: %s: %d racing reads served the content before removal, %d after, %d refused; %d audits replayed late", tc.name, early, late, refused, replayed)
		})
	}
}
