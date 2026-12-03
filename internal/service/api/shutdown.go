package api

import (
	"context"
	"net"
	"net/http"
	"sync"
)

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

func (o *openingConnections) shutdown(ctx context.Context, server *http.Server) error {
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
	return server.Shutdown(ctx)
}
