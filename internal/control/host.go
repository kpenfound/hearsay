package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Host owns retained storage and its separate private listener.
type Host struct {
	Store    *inbox.Store
	listener net.Listener
	handler  http.Handler
	once     sync.Once
	closeErr error
}

// OpenHost opens sole-writer storage and binds a private listener before sources start.
func OpenHost(ctx context.Context, opts inbox.Options, listen, token string) (*Host, error) {
	store, err := inbox.Open(ctx, opts)
	if err != nil {
		return nil, err
	}
	handler, err := NewHandler(ServerOptions{Identity: Identity{Deployment: opts.Deployment, ConfigDigest: opts.ConfigDigest},
		Credentials: map[string]Access{token: {Service: true}}, Backend: store, MaxRequestBytes: maxResponse})
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", listen)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("listening for private control: %w", err), store.Close())
	}
	return &Host{Store: store, listener: listener, handler: handler}, nil
}

// Address returns the separate private listener address.
func (h *Host) Address() net.Addr { return h.listener.Addr() }

// Run serves private operations until cancellation; the caller then closes the host.
func (h *Host) Run(ctx context.Context) error { return Serve(ctx, h.listener, h.handler) }

// Close releases the listener and durable writer after Run has returned.
func (h *Host) Close() error {
	h.once.Do(func() {
		err := h.listener.Close()
		if errors.Is(err, net.ErrClosed) {
			err = nil
		}
		h.closeErr = errors.Join(err, h.Store.Close())
	})
	return h.closeErr
}
