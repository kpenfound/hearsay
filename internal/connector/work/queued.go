package work

import (
	"context"
	"errors"
	"net/http"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// AcceptanceKind identifies validated source requests replayed inside a window.
const AcceptanceKind = "ingest.work"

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

// AccessModel implements [connector.AccessClaimer]. Artifact ids begin with
// their project, and an owner source inherits its work source's lists.
func (c *Connector) AccessModel() connector.AccessModel {
	return connector.AccessModel{Domain: "work:" + c.workSource(), Placed: true}
}

// AcceptedAccess implements [connector.AccessClaimer]. A project carries its own
// list and propagates it; everything else inherits its project's.
func (c *Connector) AcceptedAccess(caller string, raw []byte) ([]connector.AccessClaim, error) {
	req, err := push.Decode[Request](raw)
	if err != nil {
		return nil, err
	}
	artifact, err := c.check(caller, req)
	if err != nil {
		return nil, err
	}
	if req.Deleted {
		return nil, errors.New("a deletion makes no access claim")
	}
	claim := connector.AccessClaim{AccessRef: connector.AccessRef{Source: c.source, Container: req.Project, Artifact: artifact}}
	if req.Kind != "project" {
		claim.Inherits = &connector.AccessRef{Source: c.workSource(), Container: req.Project, Artifact: req.Project}
		return []connector.AccessClaim{claim}, nil
	}
	author := caller
	if req.fields["author"] {
		author = req.Author
	}
	if claim.ACL, err = c.projectACL(caller, author, req.Repos); err != nil {
		return nil, err
	}
	claim.Propagates = true
	return []connector.AccessClaim{claim}, nil
}
