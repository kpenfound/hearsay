//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/service/api"
	"github.com/kpenfound/hearsay/internal/window"
)

func TestConversationDeletionFencesUncommittedRebuild(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		separate, command, failing bool
	}{
		{name: "queued then blocked at rebuild commit"},
		{name: "separate services, requested through the API and blocked", separate: true},
		{name: "separate services, requested through the command line and blocked", separate: true, command: true},
		{name: "separate services, requested through the command line and failing", separate: true, command: true, failing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &conversationStub{}
			server := httptest.NewServer(stub)
			t.Cleanup(server.Close)
			dir := writeStackConfig(t, conversationConfig(t, server.URL))
			tokens := map[string]string{"kyle": "e2e-kyle-token", "ann": "e2e-ann-token", "kern": "e2e-kern-token", "scout": "e2e-scout-token", "tracker": "e2e-tracker-token"}
			database := dbtest.Create(t, "deletion_e2e")
			for key, value := range map[string]string{
				"HEARSAY_DATABASE_URL": database, "HEARSAY_E2E_KYLE_TOKEN": tokens["kyle"],
				"HEARSAY_E2E_ANN_TOKEN": tokens["ann"], "HEARSAY_KERN_TOKEN": tokens["kern"],
				"HEARSAY_E2E_SCOUT_TOKEN": tokens["scout"], "HEARSAY_E2E_TRACKER_TOKEN": tokens["tracker"],
				"HEARSAY_E2E_MODEL_KEY": "model-stub-key", "HEARSAY_DISTILL_QUIET": "0", "HEARSAY_CONTROL_TOKEN": e2eControlToken,
			} {
				t.Setenv(key, value)
			}
			r := newE2ERun(t, tokens)
			clock := &admittedStackClock{now: time.Now(), admit: make(chan struct{})}
			var stop func()
			if tc.separate {
				services := newServiceStack(t, r, dir, database, clock)
				services.start(fourServices...)
				stop = func() { services.stop("api", "assert-worker", "distiller", "connectors") }
			} else {
				stop, _, _ = r.startAllWithClock(dir, clock, "/healthz")
			}
			drainer := r.ingestion(dir, database)
			backend := drainer.Backend
			pool, err := db.Connect(t.Context(), database)
			if err != nil {
				t.Fatal(err)
			}
			var held pgx.Tx
			defer func() {
				r.recordFailureState(backend, dir, database, clock)
				if held != nil {
					_ = held.Rollback(context.WithoutCancel(t.Context()))
				}
				stop()
				pool.Close()
			}()
			repository, err := config.Load(dir)
			if err != nil {
				t.Fatal(err)
			}
			digest, err := repository.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			jobs, err := queue.New(pool, queue.Config{Kind: queue.Kind{Name: "distill"}})
			if err != nil {
				t.Fatal(err)
			}
			for i, text := range []string{
				"I decided the platform team owns the shared cache, codename " + deletedWord + ".",
				"I booked the March flight to Lisbon.",
			} {
				raw, err := json.Marshal(map[string]any{"owner": "kyle", "conversation": "conv-1", "exchange": fmt.Sprintf("x%d", i), "role": "owner",
					"time": time.Date(2026, 11, 20, 9, i, 0, 0, time.UTC).Format(time.RFC3339), "text": text})
				if err != nil {
					t.Fatal(err)
				}
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+r.hooks+"/hooks/kern", strings.NewReader(string(raw)))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+tokens["kern"])
				req.Header.Set("Content-Type", "application/json")
				if code, _ := r.do(req); code != http.StatusAccepted {
					t.Fatalf("accept conversation message = %d", code)
				}
			}
			r.drain(drainer, "initial-conversation")
			var cache, trip l1.Stored
			waitUntil(t, "both conversation segments being served in a quiet window", 3*time.Minute, r.stderr, func() string {
				status, err := window.ReadStatus(t.Context(), backend, clock.Now())
				if err != nil {
					t.Fatal(err)
				}
				if status.State == "complete" {
					docs, err := l1.New(pool).List(t.Context(), l1.ListOptions{Source: "kern"})
					if err != nil {
						t.Fatal(err)
					}
					for _, doc := range docs {
						if strings.Contains(doc.RawText, deletedWord) {
							cache = doc
						} else if strings.Contains(doc.RawText, "Lisbon") {
							trip = doc
						}
					}
					if cache.ID != "" && trip.ID != "" {
						code, body := r.callAs("kyle", "kern", false, "get_l1", map[string]string{"id": cache.ID})
						if code != http.StatusOK || !strings.Contains(string(body), deletedWord) {
							t.Fatalf("initial segment = status %d, contains expected words=%t", code, strings.Contains(string(body), deletedWord))
						}
						return ""
					}
				}
				clock.advance()
				return fmt.Sprintf("state=%s stage=%s failure=%s", status.State, status.Window.Stage, status.Failure)
			})
			before, err := window.ReadStatus(t.Context(), backend, clock.Now())
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(3 * time.Minute)
			var deleted api.Deleted
			var code int
			var body []byte
			if tc.command {
				deleted = deleteByCommand(t, r, dir, database, cache.L0Refs)
			} else {
				code, body = r.callAs("kyle", "kern", false, "delete", map[string]any{"event_ids": cache.L0Refs, "idempotency_id": "delete-cache"})
				if code != http.StatusOK || json.Unmarshal(body, &deleted) != nil || deleted.DeletionID == "" || !slices.Equal(deleted.Deleted, cache.L0Refs) {
					t.Fatalf("delete = status %d, valid outcome=%t", code, deleted.DeletionID != "")
				}
			}
			assertExcluded := func(phase string) {
				t.Helper()
				stored, err := l1.New(pool).Get(t.Context(), cache.ID)
				if err != nil || !stored.DistilledAt.Equal(cache.DistilledAt) || !slices.Equal(stored.L0Refs, cache.L0Refs) {
					t.Fatalf("%s: original derived row not retained: %v", phase, err)
				}
				var redacted, rebuilt int
				if err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM l0_events WHERE id=ANY($1) AND deletion=$2 AND NOT payload ? 'text'),
    (SELECT count(*) FROM l0_deletion_rebuilds WHERE deletion=$2)`, cache.L0Refs, deleted.DeletionID).Scan(&redacted, &rebuilt); err != nil {
					t.Fatal(err)
				}
				if redacted != len(cache.L0Refs) || rebuilt != 0 {
					t.Fatalf("%s: redacted=%d rebuilt=%d", phase, redacted, rebuilt)
				}
				pending, err := safety.Pending(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				for _, request := range []struct {
					call string
					args map[string]string
				}{
					{"get_l1", map[string]string{"id": cache.ID}},
					{"search", map[string]string{"scope": memoryScope, "query": deletedWord}},
					{"get_bundle", map[string]string{"scope": memoryScope}},
				} {
					code, body := r.callAs("kyle", "kern", false, request.call, request.args)
					t.Logf("EVIDENCE: %s %s status=%d deleted_words=%t redacted=%d rebuilds=%d unchanged_derived_row=true pending_fences=%d", phase, request.call, code, strings.Contains(string(body), deletedWord), redacted, rebuilt, len(pending))
					if !temporaryAuthorizationDenial(code, body) {
						t.Errorf("%s: %s must refuse while the deleted derived row awaits commit; status=%d", phase, request.call, code)
					}
				}
				if !slices.ContainsFunc(pending, func(f authorization.Fence) bool {
					return f.ID == deleted.DeletionID && f.Kind == authorization.Deletion
				}) {
					t.Fatalf("%s: exact deletion token missing", phase)
				}
			}
			assertExcluded("queued before admission")
			pending, err := jobs.List(t.Context(), queue.StatePending, queue.MaxLimit)
			if err != nil || !slices.ContainsFunc(pending, func(j queue.Job) bool {
				return j.TargetID == cache.ID && j.Attempt == 0 && !j.RunAfter.After(time.Now())
			}) {
				t.Fatalf("deletion has no due rebuild: %v", err)
			}
			var captured deletion.Boundary
			if tc.failing {
				if _, err := pool.Exec(t.Context(), `CREATE FUNCTION refuse_rebuild() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'rebuild refused'; END $$;
    CREATE TRIGGER refuse_rebuild BEFORE INSERT ON l0_deletion_rebuilds FOR EACH ROW EXECUTE FUNCTION refuse_rebuild()`); err != nil {
					t.Fatal(err)
				}
				waitUntil(t, "a failed rebuild awaiting its retry", time.Until(deadline), r.stderr, func() string {
					for _, state := range []queue.State{queue.StatePending, queue.StateFailed} {
						failed, err := jobs.List(t.Context(), state, queue.MaxLimit)
						if err != nil {
							t.Fatal(err)
						}
						if slices.ContainsFunc(failed, func(j queue.Job) bool { return j.TargetID == cache.ID && j.Attempt > 0 }) {
							return ""
						}
					}
					clock.advance()
					return "the rebuild has not failed"
				})
				assertExcluded("rebuild failing")
				status, err := window.ReadStatus(t.Context(), backend, clock.Now())
				if err != nil || status.LastSuccessful.Generation != before.LastSuccessful.Generation {
					t.Fatalf("failed rebuild published completion: state=%s stage=%s generation=%d error=%v", status.State, status.Window.Stage, status.Generation, err)
				}
				capture, err := control.Read[deletion.Boundary](t.Context(), backend, "deletion.boundaries", status.Window.ID)
				captured = capture.Value
				if err != nil || !slices.ContainsFunc(capture.Value.Fences, func(f authorization.Fence) bool { return f.ID == deleted.DeletionID }) {
					t.Fatalf("admitted deletion capture missing: %v", err)
				}
				if _, err := pool.Exec(t.Context(), `DROP TRIGGER refuse_rebuild ON l0_deletion_rebuilds`); err != nil {
					t.Fatal(err)
				}
			} else {
				held, err = pool.Begin(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := held.Exec(t.Context(), `LOCK TABLE l0_deletion_rebuilds IN SHARE MODE`); err != nil {
					t.Fatal(err)
				}
				waitUntil(t, "the running rebuild waiting to commit its provenance cleanup", time.Until(deadline), r.stderr, func() string {
					var blocked bool
					err := pool.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation='l0_deletion_rebuilds'::regclass AND mode='RowExclusiveLock' AND NOT granted)`).Scan(&blocked)
					if err != nil {
						t.Fatal(err)
					}
					if blocked {
						return ""
					}
					clock.advance()
					return "no rebuild transaction at the held table lock"
				})
				assertExcluded("business transaction blocked")
				status, err := window.ReadStatus(t.Context(), backend, clock.Now())
				if err != nil || status.Window.Stage != control.Distill || status.LastSuccessful.Generation != before.LastSuccessful.Generation {
					t.Fatalf("blocked rebuild published completion: state=%s stage=%s generation=%d error=%v", status.State, status.Window.Stage, status.Generation, err)
				}
				for _, task := range status.Tasks {
					completion, err := control.Read[control.Completion](t.Context(), backend, control.Completions, task.Assignment.ID)
					if err != nil || task.Complete || completion.Value.Complete {
						t.Fatalf("blocked transaction has completed stage evidence: %v", err)
					}
				}
				t.Logf("EVIDENCE: rebuild blocked at provenance write: stage=%s active_generation=%d published_generation=%d reservations=%d", status.Window.Stage, status.Generation, status.LastSuccessful.Generation, status.Backlog.Reservations)
				running, err := jobs.List(t.Context(), queue.StateRunning, queue.MaxLimit)
				if err != nil || !slices.ContainsFunc(running, func(j queue.Job) bool {
					return j.TargetID == cache.ID && j.Attempt == 1 && j.LeaseExpiresAt.After(time.Now())
				}) {
					t.Fatalf("blocked rebuild has no active worker lease: %v", err)
				}
				capture, err := control.Read[deletion.Boundary](t.Context(), backend, "deletion.boundaries", status.Window.ID)
				captured = capture.Value
				if err != nil || !slices.ContainsFunc(capture.Value.Fences, func(f authorization.Fence) bool { return f.ID == deleted.DeletionID }) {
					t.Fatalf("admitted deletion capture missing: %v", err)
				}
				if err := held.Commit(t.Context()); err != nil {
					t.Fatal(err)
				}
				held = nil
			}
			waitUntil(t, "verified deletion completion after the worker commit", time.Until(deadline), r.stderr, func() string {
				status, err := window.ReadStatus(t.Context(), backend, clock.Now())
				if err != nil {
					t.Fatal(err)
				}
				if status.State == "complete" && status.Generation > before.Generation {
					return ""
				}
				clock.advance()
				return fmt.Sprintf("state=%s stage=%s failure=%s", status.State, status.Window.Stage, status.Failure)
			})
			completed, err := control.Read[authorization.Fence](t.Context(), backend, "authorization.completed", deleted.DeletionID)
			if err != nil || completed.Version == 0 || !slices.Contains(captured.Fences, completed.Value) {
				t.Fatalf("completion did not retire the exact captured token: %v", err)
			}
			if _, err := safety.Snapshot(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := l1.New(pool).Get(t.Context(), cache.ID); !errors.Is(err, l1.ErrNotFound) {
				t.Fatalf("deleted segment remains after completion: %v", err)
			}
			for _, id := range append(slices.Clone(cache.L0Refs), cache.ID) {
				call := "get_l0"
				if id == cache.ID {
					call = "get_l1"
				}
				if code, _ := r.callAs("kyle", "kern", false, call, map[string]string{"id": id}); code != http.StatusNotFound {
					t.Fatalf("%s after verified deletion = %d", call, code)
				}
			}
			code, body = r.callAs("kyle", "kern", false, "get_l1", map[string]string{"id": trip.ID})
			if code != http.StatusOK || !strings.Contains(string(body), "Lisbon") || strings.Contains(string(body), deletedWord) {
				t.Fatalf("unrelated segment after deletion = status %d", code)
			}
			for _, call := range []string{"search", "get_bundle"} {
				args := map[string]string{"scope": memoryScope}
				if call == "search" {
					args["query"] = deletedWord
				}
				code, body := r.callAs("kyle", "kern", false, call, args)
				if code != http.StatusOK || strings.Contains(string(body), deletedWord) || strings.Contains(string(body), cache.ID) {
					t.Fatalf("%s after verified deletion = status %d, deleted material=%t", call, code, strings.Contains(string(body), deletedWord))
				}
			}
			var rebuilds int
			if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM l0_deletion_rebuilds WHERE deletion=$1 AND document=$2 AND outcome='deleted'`, deleted.DeletionID, cache.ID).Scan(&rebuilds); err != nil || rebuilds != 1 {
				t.Fatalf("committed deletion rebuilds=%d: %v", rebuilds, err)
			}
			t.Log("EVIDENCE: real API deletion retained its fence before admission and during the leased worker transaction; committed provenance cleanup preceded exact-token retirement and safe reads")
		})
	}
}

func deleteByCommand(t *testing.T, r *e2eRun, dir, database string, events []string) api.Deleted {
	t.Helper()
	if len(events) != 1 {
		t.Fatalf("the command deletes one event at a time, not %v", events)
	}
	var stdout, stderr bytes.Buffer
	if err := run(t.Context(), []string{"delete", "--event", events[0], "--apply", "--principal", "kyle", "--reason", "asked for", "--json",
		"--config", dir, "--database-url", database, "--control-url", "http://" + r.controlAddr, "--deployment", "e2e"}, &stdout, &stderr); err != nil {
		t.Fatalf("hearsay delete = %v\n%s", err, stderr.String())
	}
	var applied deletion.Applied
	if err := json.Unmarshal(stdout.Bytes(), &applied); err != nil || applied.Deletion == "" || !slices.Equal(applied.Events, events) {
		t.Fatalf("hearsay delete answered no valid outcome: %v", err)
	}
	return api.Deleted{DeletionID: applied.Deletion, Deleted: applied.Events}
}
