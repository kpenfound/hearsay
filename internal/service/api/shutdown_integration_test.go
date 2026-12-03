//go:build integration

package api_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func TestAPICancellationClosesUnfinishedRequestHeaders(t *testing.T) {
	w, _ := projectionWorld(t)
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	var unfinished net.Conn
	go func() {
		stopped <- api.Run(ctx, &config.Config{Repo: fixture.repo}, api.Deps{Pool: w.pool, Control: fixture.backend, Listener: listener})
	}()
	defer func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("API cancellation left unfinished request headers: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("API cancellation did not join")
		}
		if unfinished != nil {
			unfinished.Close()
		}
	}()
	probe := client{server: &httptest.Server{URL: "http://" + listener.Addr().String()}, credential: testCredential}
	poll.Within(t, "API to serve before opening incomplete headers", 10*time.Second, func() bool {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, probe.server.URL+"/healthz", nil)
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == 200
	})
	var dial net.Dialer
	unfinished, err = dial.DialContext(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unfinished.Write([]byte("GET /v1/ HTTP/1.1\r\nHost: hearsay\r\n")); err != nil {
		t.Fatal(err)
	}
	if err := unfinished.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := unfinished.Read(make([]byte, 1)); err == nil {
		t.Fatal("incomplete request headers received an HTTP response")
	}
}
