//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/service/api"
	"github.com/kpenfound/hearsay/internal/service/distiller"
)

func decodeWatched(t *testing.T, body []byte) api.Watched {
	t.Helper()
	var result api.Watched
	if err := json.Unmarshal(body, &result); err != nil || result.Notifications == nil || result.Cursor == "" {
		t.Fatalf("watch = %s, %v; want notifications and cursor", body, err)
	}
	return result
}

func TestRetainedIdleWatchesAvoidPostgresOperations(t *testing.T) {
	for _, transport := range []string{"http", "mcp"} {
		t.Run(transport, func(t *testing.T) {
			w := newWatchWorld(t)
			start := watchCall(t, w.calls, bossForKyle, w.repo, "")
			args := map[string]any{"scope": w.repo, "after": start.Cursor}
			w.both(t, bossForKyle, "watch", args)
			before := w.activity.Total()
			for range 3 {
				var body string
				if transport == "http" {
					response := w.http(t, bossForKyle, "watch", args)
					body = string(response)
				} else {
					response, isError := w.mcp(t, bossForKyle, "watch", args)
					if isError {
						t.Fatal(string(response))
					}
					body = string(response)
				}
				result := decodeWatched(t, []byte(body))
				if len(result.Notifications) != 0 || result.Cursor != start.Cursor {
					t.Fatalf("idle watch advanced: %+v", result)
				}
			}
			if got := w.activity.Total(); got != before {
				t.Fatalf("retained idle watches performed Postgres operations: %d -> %d", before, got)
			}
		})
	}
}

func TestWatchPublishesOnlyCompletedGenerations(t *testing.T) {
	w := newPrivateWatchWorld(t)
	start := watchCall(t, w.calls, kyle, w.repo, "")
	ev := w.emit(t, w.src, "acme/w#1", connector.KindIssue, openACL)
	w.distil(t, w.src, "acme/w#1", []string{w.repo}, openACL, ev)
	if _, err := queue.Enqueue(t.Context(), w.pool, queue.Request{Kind: distiller.JobKind(), TargetID: l1.DocID(w.src, "acme/w#1")}); err != nil {
		t.Fatal(err)
	}
	w.pumped(t)
	if w.publish(t) {
		t.Fatal("published generation with unfinished distillation")
	}
	if got := watchCall(t, w.calls, kyle, w.repo, start.Cursor); len(got.Notifications) != 0 || got.Cursor != start.Cursor {
		t.Fatalf("failed generation leaked notification: %+v", got)
	}
	jobs, err := queue.New(w.pool, queue.Config{Kind: distiller.JobKind()})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := jobs.Claim(t.Context())
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %v, %v", claimed, err)
	}
	if _, err := jobs.Complete(t.Context(), claimed[0]); err != nil {
		t.Fatal(err)
	}
	a, complete := w.prepare(t)
	if !complete {
		t.Fatal("finished distillation did not prepare")
	}
	if got := watchCall(t, w.calls, kyle, w.repo, start.Cursor); len(got.Notifications) != 0 {
		t.Fatalf("preparation leaked notifications: %+v", got)
	}
	w.calls.WithWatch(5*time.Second, time.Millisecond)
	done := make(chan []byte, 1)
	go func() {
		body, err := w.calls.Call(t.Context(), kyle, "watch", mustJSON(t, map[string]string{"scope": w.repo, "after": start.Cursor}))
		if err != nil {
			done <- []byte(err.Error())
			return
		}
		done <- body
	}()
	poll.Within(t, "local watch waiter", time.Second, func() bool { return w.calls.WatchProjectionStatus().Waiters == 1 })
	before := w.activity.Total()
	w.completeGeneration(t, a)
	select {
	case body := <-done:
		got := decodeWatched(t, body)
		if !slices.Equal(eventsOf(got.Notifications), []string{ev}) {
			t.Fatalf("completed notifications = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("generation did not wake local watch")
	}
	if w.activity.Total() != before {
		t.Fatal("publication wake queried Postgres")
	}
}

func newPrivateWatchWorld(t *testing.T) *watchWorld {
	t.Helper()
	return newWatchWorldWith(t, func(w *watchWorld) {
		value, _ := auditFixtures.Load(w.calls)
		fixture := value.(auditFixture)
		identity := control.Identity{Deployment: "test", ConfigDigest: "test"}
		token := "private-watch-generation-test-credential"
		handler, err := control.NewHandler(control.ServerOptions{Backend: fixture.backend, Identity: identity, Credentials: map[string]control.Access{token: {Service: true}}, MaxRequestBytes: 4 << 20})
		if err != nil {
			t.Fatal(err)
		}
		owner := httptest.NewServer(handler)
		t.Cleanup(owner.Close)
		backend, err := control.NewClient(owner.URL, token, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.calls.WithAuthorization(t.Context(), backend); err != nil {
			t.Fatal(err)
		}
		fixture.backend = backend
		auditFixtures.Store(w.calls, fixture)
	})
}

func TestWatchRestartEvictionAndHistoryCatchUpPreserveOrder(t *testing.T) {
	for _, reason := range []string{"restart", "eviction", "history"} {
		t.Run(reason, func(t *testing.T) {
			w := newWatchWorld(t)
			start := watchCall(t, w.calls, kyle, w.repo, "")
			count := api.MaxNotifications + 7
			if reason == "history" {
				count = w.calls.WatchProjectionStatus().HistoryLimit + 7
			}
			want := []string{}
			for i := range count {
				artifact := fmt.Sprintf("acme/w#%d", i)
				ev := w.emit(t, w.src, artifact, connector.KindIssue, openACL)
				w.distil(t, w.src, artifact, []string{w.repo}, openACL, ev)
				want = append(want, ev)
			}
			w.pumped(t)
			if !w.publish(t) {
				t.Fatal("completed fixture did not publish")
			}
			unfinished := w.emit(t, w.src, "acme/w#unfinished", connector.KindIssue, openACL)
			w.distil(t, w.src, "acme/w#unfinished", []string{w.repo}, openACL, unfinished)
			if reason == "restart" {
				value, _ := auditFixtures.Load(w.calls)
				fixture := value.(auditFixture)
				restarted, err := api.NewCalls(w.pool, fixture.repo, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := restarted.WithAuthorization(t.Context(), fixture.backend); err != nil {
					t.Fatal(err)
				}
				restarted.WithWatch(watchWait, 0)
				w.calls = restarted
			}
			if reason == "eviction" {
				for i := range w.calls.WatchProjectionStatus().EntryLimit + 1 {
					w.calls.WithWatch(time.Nanosecond, 0)
					watchCall(t, w.calls, kyle, fmt.Sprintf("unknown:%d", i), start.Cursor)
				}
				w.calls.WithWatch(watchWait, 0)
			}
			got := []string{}
			cursor := start.Cursor
			before := w.activity.Total()
			for len(got) < len(want) {
				next := watchCall(t, w.calls, kyle, w.repo, cursor)
				if len(next.Notifications) == 0 {
					t.Fatalf("catch-up stopped at %d of %d", len(got), len(want))
				}
				got = append(got, eventsOf(next.Notifications)...)
				cursor = next.Cursor
			}
			if !slices.Equal(got, want) || w.activity.Total() == before {
				t.Fatalf("%s catch-up = %v, want %v and authoritative miss", reason, got, want)
			}
			watchCall(t, w.calls, kyle, w.repo, cursor)
			before = w.activity.Total()
			idle := watchCall(t, w.calls, kyle, w.repo, cursor)
			if len(idle.Notifications) != 0 || w.activity.Total() != before {
				t.Fatal("caught-up watch did not retain database-free idle state")
			}
			status := w.calls.WatchProjectionStatus()
			if status.Entries > status.EntryLimit || status.Bytes > status.ByteLimit || status.Waiters != 0 {
				t.Fatalf("watch retention exceeded bounds: %+v", status)
			}
		})
	}
}

func TestPrivateWatchInvalidationAndCancellationReleaseWaiters(t *testing.T) {
	for _, reason := range []string{"revoke", "delete", "disconnect", "cancel"} {
		t.Run(reason, func(t *testing.T) {
			w := newWatchWorld(t)
			value, _ := auditFixtures.Load(w.calls)
			fixture := value.(auditFixture)
			identity := control.Identity{Deployment: "test", ConfigDigest: "test"}
			token := "private-watch-test-service-credential"
			handler, err := control.NewHandler(control.ServerOptions{Backend: fixture.backend, Identity: identity, Credentials: map[string]control.Access{token: {Service: true}}, MaxRequestBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			var unavailable atomic.Bool
			owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if unavailable.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(owner.Close)
			backend, err := control.NewClient(owner.URL, token, identity)
			if err != nil {
				t.Fatal(err)
			}
			calls, err := api.NewCalls(w.pool, fixture.repo, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := calls.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			calls.WithWatch(5*time.Second, time.Millisecond)
			start := watchCall(t, w.calls, kyle, w.repo, "")
			watchCall(t, calls, kyle, w.repo, start.Cursor)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := calls.Call(ctx, kyle, "watch", mustJSON(t, map[string]string{"scope": w.repo, "after": start.Cursor}))
				done <- err
			}()
			poll.Within(t, "private watch waiter", time.Second, func() bool { return calls.WatchProjectionStatus().Waiters == 1 })
			before := w.activity.Total()
			switch reason {
			case "cancel":
				cancel()
			case "disconnect":
				unavailable.Store(true)
				digest, _ := fixture.repo.SecurityDigest()
				safety := authorization.Authority{Backend: fixture.backend, Digest: digest}
				if _, err := safety.Begin(t.Context(), "disconnect-wake", w.src, authorization.Resync); err != nil {
					t.Fatal(err)
				}
			default:
				digest, _ := fixture.repo.SecurityDigest()
				safety := authorization.Authority{Backend: backend, Digest: digest}
				kind := authorization.Resync
				if reason == "delete" {
					kind = authorization.Deletion
				}
				if _, err := safety.Begin(t.Context(), reason, w.src, kind); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-done:
				var refusal *api.Error
				if !errors.As(err, &refusal) || refusal.Status != 503 {
					t.Fatalf("invalidated watch = %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("invalidated watch did not release")
			}
			if calls.WatchProjectionStatus().Waiters != 0 || w.activity.Total() != before {
				t.Fatal("invalidation leaked a waiter or queried Postgres")
			}
		})
	}
}

func TestMalformedWatchCursorDoesNotWakePostgres(t *testing.T) {
	w := newWatchWorld(t)
	before := w.activity.Total()
	for _, cursor := range []string{"not-a-cursor", "dzE6YmFk", "dzI6"} {
		t.Run(cursor, func(t *testing.T) {
			_, err := w.calls.Call(t.Context(), kyle, "watch", mustJSON(t, map[string]string{"scope": w.repo, "after": cursor}))
			var refusal *api.Error
			if !errors.As(err, &refusal) || refusal.Status != 400 || w.activity.Total() != before {
				t.Fatalf("malformed cursor = %v; want database-free 400", err)
			}
		})
	}
}
