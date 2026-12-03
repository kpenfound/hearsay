package httpserver_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/httpserver"
)

func TestServeClosesConnectionsThatDeliveredNoRequest(t *testing.T) {
	for _, tc := range []struct{ name, sent string }{
		{"connected without bytes", ""},
		{"unfinished request headers", "GET / HTTP/1.1\r\nHost: hearsay\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, stop := start(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			conn := dial(t, listener)
			if _, err := io.WriteString(conn, tc.sent); err != nil {
				t.Fatal(err)
			}
			get(t, listener)
			began := time.Now()
			if err := stop(); err != nil {
				t.Fatalf("shutdown with an opening connection: %v", err)
			}
			if took := time.Since(began); took >= httpserver.Grace {
				t.Fatalf("opening connection consumed the whole shutdown grace: %s", took)
			}
		})
	}
}

func TestServeFinishesStartedRequestsOnCancellation(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	listener, stop := start(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/accept" {
			return
		}
		close(started)
		<-release
		w.WriteHeader(http.StatusAccepted)
	}))
	opening := dial(t, listener)
	answered := make(chan int, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPost, "http://"+listener.Addr().String()+"/accept", nil)
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			answered <- 0
			return
		}
		_ = resp.Body.Close()
		answered <- resp.StatusCode
	}()
	<-started
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	if err := opening.SetReadDeadline(time.Now().Add(httpserver.Grace)); err != nil {
		t.Fatal(err)
	}
	if _, err := opening.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("opening connection at shutdown = %v, want closed", err)
	}
	close(release)
	if code := <-answered; code != http.StatusAccepted {
		t.Fatalf("started request answered %d, want its acknowledgement", code)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

func start(t *testing.T, handler http.Handler) (net.Listener, func() error) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- httpserver.Serve(ctx, &http.Server{Handler: handler, ReadHeaderTimeout: time.Minute}, listener)
	}()
	return listener, func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(3 * httpserver.Grace):
			return context.DeadlineExceeded
		}
	}
}

func dial(t *testing.T, listener net.Listener) net.Conn {
	t.Helper()
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func get(t *testing.T, listener net.Listener) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
}
