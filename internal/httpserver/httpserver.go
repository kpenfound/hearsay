// Package httpserver owns the lifetime of the services' HTTP listeners:
// serving until cancellation, then a bounded shutdown that finishes requests
// whose handlers have started. It holds no routes and no readiness policy.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// Grace bounds how long started requests may run after cancellation.
const Grace = 5 * time.Second

// Serve serves until ctx is cancelled or the listener fails, and joins the
// server's accept loop before returning. Requests whose handlers have started
// get [Grace] to finish. A connection that has delivered no complete request
// has no work to preserve, so shutdown closes it at once:
// [http.Server.Shutdown] alone waits five seconds for one, which is the
// whole grace. Serve replaces the server's ConnState.
func Serve(ctx context.Context, server *http.Server, listener net.Listener) error {
	opening := &openingConnections{pending: map[net.Conn]struct{}{}}
	server.ConnState = opening.observe
	done := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	var serveErr error
	finished := false
	select {
	case serveErr = <-done:
		finished = true
	case <-ctx.Done():
	}
	grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), Grace)
	defer cancel()
	opening.stop()
	shutdownErr := server.Shutdown(grace)
	if shutdownErr != nil {
		shutdownErr = errors.Join(fmt.Errorf("shutting the HTTP server down: %w", shutdownErr), server.Close())
	}
	if !finished {
		serveErr = <-done
	}
	return errors.Join(serveErr, shutdownErr)
}

type openingConnections struct {
	mu       sync.Mutex
	pending  map[net.Conn]struct{}
	stopping bool
}

func (o *openingConnections) observe(conn net.Conn, state http.ConnState) {
	o.mu.Lock()
	closeNow := state == http.StateNew && o.stopping
	if state == http.StateNew && !o.stopping {
		o.pending[conn] = struct{}{}
	} else {
		delete(o.pending, conn)
	}
	o.mu.Unlock()
	if closeNow {
		_ = conn.Close()
	}
}

func (o *openingConnections) stop() {
	o.mu.Lock()
	o.stopping = true
	pending := make([]net.Conn, 0, len(o.pending))
	for conn := range o.pending {
		pending = append(pending, conn)
	}
	o.mu.Unlock()
	for _, conn := range pending {
		_ = conn.Close()
	}
}
