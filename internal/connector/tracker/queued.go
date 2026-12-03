package tracker

import (
	"context"
	"errors"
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

// AccessModel implements [connector.AccessClaimer]. Artifact ids begin with
// their project.
func (c *Connector) AccessModel() connector.AccessModel { return connector.AccessModel{Placed: true} }

// AcceptedAccess implements [connector.AccessClaimer]. With ticket_acl a comment
// inherits the list its ticket has at replay.
func (c *Connector) AcceptedAccess(_ string, raw []byte) ([]connector.AccessClaim, error) {
	req, err := push.Decode[Request](raw)
	if err != nil {
		return nil, err
	}
	if req.Deleted {
		return nil, errors.New("a deletion makes no access claim")
	}
	ev, err := c.build(req)
	if err != nil {
		return nil, err
	}
	claims, err := connector.ClaimEvents(ev)
	if err == nil && req.Kind == KindComment && c.ticketACL {
		claims[0].ACL = nil
		claims[0].Inherits = &connector.AccessRef{Source: c.source, Container: req.Project, Artifact: ev.Payload.Parent}
	}
	return claims, err
}
