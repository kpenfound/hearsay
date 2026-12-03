// Package servicetest holds the test support the worker services share.
package servicetest

import (
	"context"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/poll"
)

// Probes starts a service through run on a loopback listener and checks its
// local health and readiness endpoints without configured model capabilities.
func Probes(t *testing.T, pool *pgxpool.Pool, run func(ctx context.Context, listener net.Listener) error) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx, listener) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	client := &http.Client{Timeout: time.Second}
	get := func(path string) (int, string) {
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
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body)
	}
	if code, body := get("/healthz"); code != 200 || body != "ok\n" {
		t.Errorf("health = %d %q", code, body)
	}

	before := db.PoolActivity(pool).Snapshot()
	for range 20 {
		if code, body := get("/readyz"); code != 503 || !strings.Contains(body, "required model tier is unavailable") {
			t.Errorf("unconfigured ready = %d %q", code, body)
		}
	}
	after := db.PoolActivity(pool).Snapshot()
	if !reflect.DeepEqual(before, after) {
		t.Errorf("routine probes touched Postgres: before=%+v after=%+v", before, after)
	}
	if code, body := get("/healthz"); code != 200 || body != "ok\n" {
		t.Errorf("health = %d %q", code, body)
	}
}

// QuietAfterCleanup verifies that an idle running service closes every socket,
// then answers repeated probes across cleanup scans without Postgres activity.
func QuietAfterCleanup(t *testing.T, pool *pgxpool.Pool, listener net.Listener) {
	t.Helper()
	activity := db.PoolActivity(pool)
	poll.Within(t, "all worker pool and dedicated sockets to close", 3*time.Second, func() bool {
		return activity.Snapshot().Live == 0 && pool.Stat().TotalConns() == 0
	})
	before := activity.Snapshot()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(2 * pool.Config().HealthCheckPeriod)
	for {
		for _, path := range []string{"/healthz", "/readyz"} {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String()+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("%s = %s %s, %v", path, resp.Status, body, err)
			}
		}
		if time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-timer.C:
		case <-t.Context().Done():
			timer.Stop()
			t.Fatal(t.Context().Err())
		}
	}
	after := activity.Snapshot()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("idle service accessed Postgres: before=%+v after=%+v", before, after)
	}
}
