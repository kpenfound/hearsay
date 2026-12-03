//go:build integration

package service_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/api"
	"github.com/kpenfound/hearsay/internal/service/assertworker"
	"github.com/kpenfound/hearsay/internal/service/connectors"
	"github.com/kpenfound/hearsay/internal/service/distiller"
)

type probeBackend struct {
	inbox.Backend
	unavailable atomic.Bool
}

func (b *probeBackend) Stats(ctx context.Context) (inbox.Stats, error) {
	if b.unavailable.Load() {
		return inbox.Stats{}, inbox.ErrStorage
	}
	return b.Backend.Stats(ctx)
}

func TestServicesProbeLocalStatusWithoutDatabaseOperations(t *testing.T) {
	for _, name := range []string{"connectors", "api", "distiller", "assert-worker"} {
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			store, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test", MaxBytes: 1 << 20, MaxPending: 100, MaxPayload: 4096, OutcomeRetention: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			local := service.NewReadiness()
			backend := &probeBackend{Backend: store}
			listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = listener.Close() }()
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() { stopped <- runProbeService(ctx, name, pool, backend, local, listener) }()
			defer func() {
				cancel()
				if stopped != nil {
					select {
					case err := <-stopped:
						if err != nil {
							t.Error(err)
						}
					case <-time.After(5 * time.Second):
						t.Error("service did not join on cancellation")
					}
				}
			}()
			client := &http.Client{Timeout: time.Second}
			get := func(path string) int {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String()+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = resp.Body.Close() }()
				return resp.StatusCode
			}
			worker := name == "distiller" || name == "assert-worker"
			expected := http.StatusOK
			if worker {
				expected = http.StatusServiceUnavailable
			}
			poll.Within(t, "local role initialization", 5*time.Second, func() bool {
				status := local.Status()
				if status.Backlog == nil {
					return false
				}
				if worker {
					return status.Status == "failed" && status.Detail == "the required model tier is unavailable"
				}
				return status.Status == "ok"
			})
			if got := get("/readyz"); got != expected {
				t.Fatalf("ready = %d, want %d", got, expected)
			}
			before := db.PoolActivity(pool).Snapshot()
			for range 25 {
				if got := get("/healthz"); got != 200 {
					t.Fatalf("health = %d", got)
				}
				if got := get("/readyz"); got != expected {
					t.Fatalf("ready = %d", got)
				}
			}
			after := db.PoolActivity(pool).Snapshot()
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("probes touched Postgres: before=%+v after=%+v", before, after)
			}
			local.StageResult(errors.New("private stage error"))
			if got := get("/readyz"); got != 503 {
				t.Fatalf("stage failure readiness = %d", got)
			}
			local.StageResult(nil)
			if got := get("/readyz"); got != expected {
				t.Fatalf("recovered readiness = %d", got)
			}
			if worker {
				backend.unavailable.Store(true)
			} else if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			poll.Within(t, "storage failure readiness", 5*time.Second, func() bool { return local.Status().Detail == "durable storage or private control is unavailable" })
			if got := get("/readyz"); got != 503 {
				t.Fatalf("storage failure readiness = %d", got)
			}
			if got := get("/healthz"); got != 200 {
				t.Fatalf("failed process liveness = %d", got)
			}
			if worker {
				backend.unavailable.Store(false)
				poll.Within(t, "control observation recovery", 5*time.Second, func() bool {
					return local.Status().Detail == "the required model tier is unavailable"
				})
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-stopped:
					stopped = nil
					if !errors.Is(err, inbox.ErrStorage) {
						t.Fatalf("worker storage loss = %v, want storage error", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("worker did not stop after losing admission storage")
				}
			}
			if final := db.PoolActivity(pool).Snapshot(); !reflect.DeepEqual(after, final) {
				t.Fatalf("local failures touched Postgres: %+v", final)
			}
		})
	}
}

func TestServicesJoinCancellationWithAnOpeningConnection(t *testing.T) {
	for _, name := range []string{"connectors", "api", "distiller", "assert-worker"} {
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			store, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test", MaxBytes: 1 << 20, MaxPending: 100, MaxPayload: 4096, OutcomeRetention: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = listener.Close() }()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := make(chan error, 1)
			go func() { stopped <- runProbeService(ctx, name, pool, store, service.NewReadiness(), listener) }()
			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
			poll.Within(t, "the service to answer behind the opening connection", 5*time.Second, func() bool {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String()+"/healthz", nil)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := client.Do(req)
				if err != nil {
					return false
				}
				_ = resp.Body.Close()
				return resp.StatusCode == http.StatusOK
			})
			cancel()
			select {
			case err := <-stopped:
				if err != nil {
					t.Fatalf("cancellation with an opening connection = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("service did not join on cancellation")
			}
		})
	}
}

func runProbeService(ctx context.Context, name string, pool *pgxpool.Pool, backend inbox.Backend, local *service.Readiness, listener net.Listener) error {
	cfg := &config.Config{}
	switch name {
	case "api":
		return api.Run(ctx, cfg, api.Deps{Pool: pool, Control: backend, Readiness: local, Listener: listener})
	case "distiller":
		return distiller.Run(ctx, cfg, distiller.Deps{Pool: pool, Control: backend, Readiness: local, Listener: listener})
	case "assert-worker":
		return assertworker.Run(ctx, cfg, assertworker.Deps{Pool: pool, Control: backend, Readiness: local, Listener: listener})
	default:
		return connectors.Run(ctx, cfg, connectors.Deps{Pool: pool, Control: backend, Readiness: local, Listener: listener, Sink: &connector.Recorder{}, Cursors: connector.NewMemoryCursors()})
	}
}

func TestEveryServiceRejectsAnIncompatibleSchemaAtStartup(t *testing.T) {
	pool, err := db.Open(t.Context(), dbtest.Create(t, "probe_startup"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, name := range []string{"connectors", "api", "distiller", "assert-worker"} {
		t.Run(name, func(t *testing.T) {
			err := runProbeService(t.Context(), name, pool, nil, service.NewReadiness(), nil)
			if !errors.Is(err, db.ErrSchemaBehind) {
				t.Fatalf("startup = %v, want incompatible schema refusal", err)
			}
		})
	}
}

func TestPrivateControlReadinessDetectsFailureAndRecovery(t *testing.T) {
	store, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test", MaxBytes: 1 << 20, MaxPending: 100, MaxPayload: 4096, OutcomeRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	identity := control.Identity{Deployment: "test", ConfigDigest: "test"}
	token := "test-control-credential-at-least-32-bytes"
	handler, err := control.NewHandler(control.ServerOptions{Backend: store, Identity: identity, MaxRequestBytes: 1 << 20, Credentials: map[string]control.Access{token: {Service: true}}})
	if err != nil {
		t.Fatal(err)
	}
	var unavailable atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unavailable.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	client, err := control.NewClient(server.URL, token, identity)
	if err != nil {
		t.Fatal(err)
	}
	local, stop, err := service.InitializeReadiness(t.Context(), nil, client, config.Control{MaxPending: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	poll.Within(t, "client initialization", 5*time.Second, func() bool { return local.Status().Status == "ok" })
	for _, tc := range []struct {
		name   string
		change func()
		want   string
	}{
		{"unavailable private owner", func() { unavailable.Store(true) }, "failed"},
		{"owner recovery", func() { unavailable.Store(false) }, "ok"},
		{"backpressure", func() {
			if _, err := store.Append(t.Context(), inbox.AppendRequest{Kind: "test", Identity: "test", Owner: "test", Payload: []byte("event")}); err != nil {
				t.Fatal(err)
			}
		}, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.change()
			poll.Within(t, "reported control state", 5*time.Second, func() bool { return local.Status().Status == tc.want })
		})
	}
}
