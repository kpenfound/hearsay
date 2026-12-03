package tracker

import (
	"context"
	"net/http"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// AcceptanceKind identifies validated source requests replayed inside a window.
const AcceptanceKind = "ingest.tracker"

// HandlerQueued authenticates and validates requests before durable acceptance.
func (c *Connector) HandlerQueued(factory connector.AcceptanceFactory) http.Handler {
	return push.Queue(c.options(nil), c.source, AcceptanceKind, factory, c.checkAccepted)
}

func (c *Connector) checkAccepted(caller string, req Request) error {
	if req.Deleted {
		_, err := c.artifact(req)
		return err
	}
	_, err := c.build(req)
	return err
}

// ReplayAccepted applies the request through its transaction-bound source gate.
func (c *Connector) ReplayAccepted(ctx context.Context, sink connector.Sink, caller string, raw []byte) (inbox.Outcome, error) {
	return push.Replay(ctx, caller, raw, c.options(sink).Process)
}
