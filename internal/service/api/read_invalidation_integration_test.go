//go:build integration

package api_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector/discord"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l2"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/api"
)

type overtakenInvalidation struct {
	inbox.Backend
	once   sync.Once
	others func()
}

func (b *overtakenInvalidation) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	for _, change := range batch.Changes {
		if change.Namespace == "read_content" {
			b.once.Do(b.others)
		}
	}
	return b.Backend.Accept(ctx, batch)
}

const decidedStance = `"current":"each service team","tier":"ratified"`

type privateOwner struct {
	store *inbox.Store
	url   string
}

var privateIdentity = control.Identity{Deployment: "test", ConfigDigest: "test"}

const privateToken = "private-invalidation-test-service-credential"

func openPrivateOwner(t *testing.T) privateOwner {
	t.Helper()
	store := controltest.Open(t)
	handler, err := control.NewHandler(control.ServerOptions{Backend: store, Identity: privateIdentity,
		Credentials: map[string]control.Access{privateToken: {Service: true}}, MaxRequestBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return privateOwner{store: store, url: server.URL}
}

func (o privateOwner) client(t *testing.T) inbox.Backend {
	t.Helper()
	client, err := control.NewClient(o.url, privateToken, privateIdentity)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func runAPI(t *testing.T, pool *pgxpool.Pool, repo config.Repo, backend inbox.Backend, apps ...*discord.App) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- api.Run(ctx, &config.Config{Repo: repo}, api.Deps{Pool: pool, Control: backend, Listener: listener, Readiness: service.NewReadiness(), Discord: apps})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	url := "http://" + listener.Addr().String()
	poll.Within(t, "API readiness", 10*time.Second, func() bool {
		response, err := http.Get(url + "/readyz")
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	})
	return url
}

func TestOvertakenReadInvalidationConfirmsCommittedDecisions(t *testing.T) {
	for _, tc := range []struct {
		name     string
		requests func(d *decideWorld) [3]map[string]any
		gestures int
	}{
		{"one decision sent to three processes", func(d *decideWorld) [3]map[string]any {
			same := ratifyArgs(d.src+"-shared", d.second.ID)
			return [3]map[string]any{same, same, same}
		}, 1},
		{"three decisions in three processes", func(d *decideWorld) [3]map[string]any {
			return [3]map[string]any{ratifyArgs(d.src+"-a", d.second.ID), demoteArgs(d.src+"-b", d.second.ID), ratifyArgs(d.src+"-c", d.second.ID)}
		}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newDecideWorld(t, config.Authority{})
			owner := openPrivateOwner(t)
			requests := tc.requests(d)
			b, c := runAPI(t, d.pool, d.repo, owner.client(t)), runAPI(t, d.pool, d.repo, owner.client(t))
			decide := func(url string, args map[string]any) {
				t.Helper()
				status, body, err := invoke(t, url, d.tokens, false, kyleOnly, "decide", args)
				if err != nil || status != http.StatusOK {
					t.Errorf("decide %v = %d %s, %v", args, status, body, err)
				}
			}
			held := &overtakenInvalidation{Backend: owner.client(t), others: func() {
				decide(b, requests[1])
				decide(c, requests[2])
			}}
			a := runAPI(t, d.pool, d.repo, held)

			reader, err := api.NewCalls(d.pool, d.repo, nil)
			if err != nil {
				t.Fatal(err)
			}
			backend := owner.client(t)
			if err := reader.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			if err := reader.EnableReadProjections(t.Context()); err != nil {
				t.Fatal(err)
			}
			args := mustJSON(t, map[string]any{"scope": d.scope})
			before, err := reader.Call(t.Context(), kyle, "get_bundle", args)
			if err != nil || strings.Contains(string(before), decidedStance) {
				t.Fatalf("bundle before decisions = %s, %v", before, err)
			}
			decide(a, requests[0])
			after, err := reader.Call(t.Context(), kyle, "get_bundle", args)
			if err != nil || !strings.Contains(string(after), decidedStance) {
				t.Fatalf("bundle after decisions = %s, %v", after, err)
			}
			if got := len(d.ledger(t)); got != tc.gestures {
				t.Fatalf("ledger holds %d gestures, want %d", got, tc.gestures)
			}
		})
	}
}

func TestOvertakenReadInvalidationRejectsOlderPreparation(t *testing.T) {
	d := newDecideWorld(t, config.Authority{})
	owner := openPrivateOwner(t)
	b, c := runAPI(t, d.pool, d.repo, owner.client(t)), runAPI(t, d.pool, d.repo, owner.client(t))
	requests := []map[string]any{ratifyArgs(d.src+"-p1", d.second.ID), demoteArgs(d.src+"-p2", d.second.ID), ratifyArgs(d.src+"-p3", d.second.ID)}
	decide := func(url string, args map[string]any) {
		t.Helper()
		status, body, err := invoke(t, url, d.tokens, false, kyleOnly, "decide", args)
		if err != nil || status != http.StatusOK {
			t.Errorf("decide %v = %d %s, %v", args, status, body, err)
		}
	}
	held := &overtakenInvalidation{Backend: owner.client(t), others: func() {
		decide(b, requests[1])
		decide(c, requests[2])
	}}
	args := map[string]any{"scope": d.scope}
	a := runAPI(t, d.pool, d.repo, held)
	bundle := func() string {
		t.Helper()
		status, body, err := invoke(t, a, d.tokens, false, kyleOnly, "get_bundle", args)
		if err != nil || status != http.StatusOK {
			t.Fatalf("get_bundle = %d %s, %v", status, body, err)
		}
		return string(body)
	}
	bundle()
	backend := owner.store
	fence, err := backend.AcquireFence(t.Context(), "overtaken-window")
	if err != nil {
		t.Fatal(err)
	}
	assignment := control.Assignment{ID: "overtaken-prepare", WindowID: "overtaken-window", Generation: 1, Fence: fence,
		Participant: "api-reads", Stage: control.Projection, ExpiresAt: time.Now().Add(time.Minute)}
	if _, err := control.Put(t.Context(), backend, control.Assignments, assignment.Participant, 0, fence, assignment); err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	if done, err := control.Wait[control.Completion](wait, backend, control.Completions, assignment.ID, 0); err != nil || !done.Value.Complete {
		t.Fatalf("preparation = %+v, %v", done, err)
	}
	decide(a, requests[0])
	publication := control.PublishGeneration{WindowID: assignment.WindowID, Generation: 1, Fence: fence, CompletedAt: time.Now().UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, 0, fence, publication); err != nil {
		t.Fatal(err)
	}
	if body := bundle(); !strings.Contains(body, decidedStance) {
		t.Fatalf("preparation older than the decisions was served: %s", body)
	}
}

func TestOvertakenReadInvalidationConfirmsDiscordCommands(t *testing.T) {
	w := newDiscordWorld(t)
	for i := range w.repo.Principals {
		w.repo.Principals[i].TokenEnv = "HEARSAY_TEST_DISCORD_API_TOKEN_" + strings.ToUpper(w.repo.Principals[i].ID)
		t.Setenv(w.repo.Principals[i].TokenEnv, "test-discord-api-credential-"+w.repo.Principals[i].ID)
	}
	owner := openPrivateOwner(t)
	pin := interaction{user: "kyle", channel: w.thread, threadType: true, sub: discord.CommandPin}
	b, c := runAPI(t, w.pool, w.repo, owner.client(t), w.app), runAPI(t, w.pool, w.repo, owner.client(t), w.app)
	graph := l2.New(w.pool)
	command := func(url string) {
		t.Helper()
		w.server.URL = url
		event, answer := w.answer(t, pin)
		if strings.Contains(answer, "could not confirm") {
			t.Errorf("committed command answered %q", answer)
		}
		if _, err := graph.GestureByEvent(t.Context(), event); err != nil {
			t.Errorf("command's gesture: %v", err)
		}
	}
	held := &overtakenInvalidation{Backend: owner.client(t), others: func() {
		command(b)
		command(c)
	}}
	command(runAPI(t, w.pool, w.repo, held, w.app))
}
