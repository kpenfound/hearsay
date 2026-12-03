//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func TestAPIServiceRefreshesThroughPrivateWindowControl(t *testing.T) {
	w, activity := projectionWorld(t)
	endpoint := w.sessionEndpoint(t, "private-session")
	endpoint.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, endpoint.started)
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	identity := control.Identity{Deployment: "test", ConfigDigest: "test"}
	token := "private-read-test-service-credential"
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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	local := service.NewReadiness()
	go func() {
		stopped <- api.Run(ctx, &config.Config{Repo: fixture.repo}, api.Deps{Pool: w.pool, Control: backend, Listener: listener, Readiness: local})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(10 * time.Second):
			t.Error("API service did not join")
		}
	})
	client := client{server: &httptest.Server{URL: "http://" + listener.Addr().String()}, credential: testCredential}
	poll.Within(t, "API startup readiness", 10*time.Second, func() bool {
		request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, client.server.URL+"/readyz", nil)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == 200
	})
	caller := api.Caller{Principal: "kyle", Agent: "shed", Session: "private-session"}
	args := map[string]any{"scope": w.scope}
	client.http(t, caller, "get_bundle", args)
	client.http(t, caller, "get_l1", map[string]any{"id": w.issue})
	before := activity.Total()
	client.mcp(t, caller, "get_bundle", args)
	client.mcp(t, caller, "get_l1", map[string]any{"id": w.issue})
	if activity.Total() != before {
		t.Fatal("running service warm reads queried Postgres")
	}

	unavailable.Store(true)
	if _, err := control.Put(t.Context(), fixture.backend, control.Assignments, "api-reads", 0, 0, control.Assignment{}); err != nil {
		t.Fatal(err)
	}
	poll.Within(t, "read loops discard retained state after control loss", 5*time.Second, func() bool {
		request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, client.server.URL+"/v1/read-status", nil)
		request.Header.Set(api.PrincipalHeader, caller.Principal)
		request.Header.Set(api.AuthorizationHeader, "Bearer "+testCredential(caller.Principal))
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var status api.ReadProjectionStatus
		if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
			t.Fatal(err)
		}
		return response.StatusCode == 200 && status.Entries == 0 && local.Status().Status == "failed"
	})
	for _, tc := range []struct {
		path string
		want int
	}{{"/healthz", 200}, {"/readyz", 503}} {
		t.Run(tc.path, func(t *testing.T) {
			request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, client.server.URL+tc.path, nil)
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != tc.want {
				t.Fatalf("%s = %d, want %d", tc.path, response.StatusCode, tc.want)
			}
		})
	}
	httpReply, mcpReply := client.both(t, caller, "get_bundle", args)
	if httpReply.status != 503 || !mcpReply.isError {
		t.Fatalf("control outage served protected content: HTTP %+v, MCP %+v", httpReply, mcpReply)
	}
	if activity.Total() != before {
		t.Fatal("control loss or failed protected reads queried Postgres")
	}
	unavailable.Store(false)
	poll.Within(t, "read loops and readiness recover through private control", 5*time.Second, func() bool {
		return local.Status().Status == "ok"
	})
	client.http(t, caller, "get_bundle", args)
	client.http(t, caller, "get_l1", map[string]any{"id": w.issue})
	fence, err := backend.AcquireFence(t.Context(), "private-window")
	if err != nil {
		t.Fatal(err)
	}
	a := control.Assignment{ID: "private-prepare", WindowID: "private-window", Generation: 1, Fence: fence, Participant: "api-reads", Stage: control.Projection, ExpiresAt: time.Now().Add(time.Minute)}
	if _, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, 1, fence, a); err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	completion, err := control.Wait[control.Completion](wait, backend, control.Completions, a.ID, 0)
	if err != nil || !completion.Value.Complete {
		t.Fatalf("private preparation = %+v, %v", completion, err)
	}
	publication := control.PublishGeneration{WindowID: a.WindowID, Generation: 1, Fence: fence, CompletedAt: time.Now().UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, 0, fence, publication); err != nil {
		t.Fatal(err)
	}
	before = activity.Total()
	body := client.http(t, caller, "get_bundle", args)
	var result struct {
		Freshness struct {
			Generation uint64
			Origin     string
		}
	}
	if err := json.Unmarshal(body, &result); err != nil || result.Freshness.Generation != 1 || result.Freshness.Origin != "completed_window" {
		t.Fatalf("private publication = %s, %v", body, err)
	}
	client.mcp(t, caller, "get_bundle", args)
	if activity.Total() != before {
		t.Fatal("prepared warm read queried Postgres")
	}
	digest, err := fixture.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	safety := authorization.Authority{Backend: backend, Digest: digest}
	if _, err := safety.Begin(t.Context(), "private-delete", "scope", authorization.Deletion); err != nil {
		t.Fatal(err)
	}
	status, body := client.post(t, "/v1/get_bundle", caller, string(mustJSON(t, args)))
	if status != 503 {
		t.Fatalf("private invalidation returned protected response: %d %s", status, body)
	}
}
