package agent

import (
	"context"
	"net/http"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// AcceptanceKind identifies validated source requests replayed inside a window.
const AcceptanceKind = "ingest.agent"

// HandlerQueued authenticates and validates requests before durable acceptance.
func (c *Connector) HandlerQueued(factory connector.AcceptanceFactory) http.Handler {
	return push.Queue(c.options(nil), c.source, AcceptanceKind, factory, c.checkAccepted)
}

func (c *Connector) checkAccepted(caller string, req Request) error {
	_, err := c.check(caller, req)
	return err
}

// ReplayAccepted applies the request through its transaction-bound source gate.
func (c *Connector) ReplayAccepted(ctx context.Context, sink connector.Sink, caller string, raw []byte) (inbox.Outcome, error) {
	return push.Replay(ctx, caller, raw, c.options(sink).Process)
}

// AccessModel implements [connector.AccessClaimer]. A session id is compared
// across every agent source, because the API refuses one that is ambiguous.
func (c *Connector) AccessModel() connector.AccessModel {
	return connector.AccessModel{Domain: "sessions"}
}

// AcceptedAccess implements [connector.AccessClaimer].
func (c *Connector) AcceptedAccess(caller string, raw []byte) ([]connector.AccessClaim, error) {
	req, err := push.Decode[Request](raw)
	if err != nil {
		return nil, err
	}
	ev, err := c.check(caller, req)
	if err != nil {
		return nil, err
	}
	return connector.ClaimEvents(ev)
}
