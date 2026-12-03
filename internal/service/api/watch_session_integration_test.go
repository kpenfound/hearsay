//go:build integration

package api_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func TestRetainedWatchSessionProofAndCallerIsolation(t *testing.T) {
	w, activity := projectionWorld(t)
	endpoint := w.sessionEndpoint(t, "watch-session")
	endpoint.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, endpoint.started)
	repo := repo(w.src)
	for i := range repo.Principals {
		if repo.Principals[i].ID == "shed" {
			repo.Principals[i].Class = principal.ClassOrchestrator
		}
	}
	calls, err := trustedCalls(t, w.pool, repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls.WithWatch(20*time.Millisecond, time.Millisecond)
	server := httptest.NewServer(api.Handler(calls, w.pool))
	t.Cleanup(server.Close)
	client := client{server: server, credential: testCredential}
	caller := api.Caller{Principal: "kyle", Agent: "shed", Session: endpoint.session}
	start := decodeWatched(t, client.http(t, caller, "watch", map[string]string{"scope": w.scope}))
	args := map[string]string{"scope": w.scope, "after": start.Cursor}
	before := activity.Total()
	for range 2 {
		client.both(t, caller, "watch", args)
	}
	if activity.Total() != before {
		t.Fatal("retained session watch queried reach, ACLs, session or audit tables")
	}
	for _, other := range []api.Caller{
		{Principal: "sam", Agent: "shed", Session: endpoint.session},
		{Principal: "kyle", Agent: "peek", Session: endpoint.session},
		{Principal: "kyle", Agent: "shed", Session: "missing"},
	} {
		t.Run(other.Principal+"/"+other.Agent+"/"+other.Session, func(t *testing.T) {
			http, mcp := client.both(t, other, "watch", args)
			if http.status < 400 || !mcp.isError {
				t.Fatalf("another caller reused session proof: HTTP %+v, MCP %+v", http, mcp)
			}
		})
	}
}

func TestWatchSubscriptionsAndHistoryUseIndependentBounds(t *testing.T) {
	for _, bound := range []string{"waiters", "bytes", "expiry"} {
		t.Run(bound, func(t *testing.T) {
			w := newWatchWorld(t)
			start := watchCall(t, w.calls, kyle, w.repo, "")
			switch bound {
			case "expiry":
				w.calls.WithWatchRetention(20 * time.Millisecond)
				w.calls.WithWatch(40*time.Millisecond, 0)
				watchCall(t, w.calls, kyle, w.repo, start.Cursor)
				before := w.activity.Total()
				again := watchCall(t, w.calls, kyle, w.repo, start.Cursor)
				if again.Cursor != start.Cursor || len(again.Notifications) != 0 || w.activity.Total() == before {
					t.Fatal("expired watch request did not use safe authoritative catch-up")
				}
			case "bytes":
				w.calls.WithWatch(time.Nanosecond, 0)
				for i := range 20 {
					scope := strings.Repeat("s", api.MaxRequest/2) + string(rune('a'+i))
					watchCall(t, w.calls, kyle, scope, start.Cursor)
				}
				status := w.calls.WatchProjectionStatus()
				if status.Bytes > status.ByteLimit || status.Entries >= 20 || status.Entries == 0 {
					t.Fatalf("watch byte retention = %+v", status)
				}
			case "waiters":
				w.calls.WithWatch(10*time.Second, 0)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				limit := w.calls.WatchProjectionStatus().WaiterLimit
				done := make(chan error, limit)
				args := mustJSON(t, map[string]string{"scope": w.repo, "after": start.Cursor})
				before := w.activity.Total()
				for range limit {
					go func() {
						_, err := w.calls.Call(ctx, kyle, "watch", args)
						done <- err
					}()
				}
				poll.Within(t, "bounded local watch subscriptions", 5*time.Second, func() bool { return w.calls.WatchProjectionStatus().Waiters == limit })
				_, err := w.calls.Call(t.Context(), kyle, "watch", args)
				var refusal *api.Error
				if !errors.As(err, &refusal) || refusal.Status != 503 || w.activity.Total() != before {
					t.Fatalf("excess watch = %v; want database-free capacity refusal", err)
				}
				cancel()
				for range limit {
					select {
					case <-done:
					case <-time.After(time.Second):
						t.Fatal("cancelled subscription did not release")
					}
				}
				if w.calls.WatchProjectionStatus().Waiters != 0 {
					t.Fatal("watch subscriptions leaked")
				}
			}
		})
	}
}
