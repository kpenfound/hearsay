package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// AcceptanceKind identifies normalized signed webhook deliveries.
const AcceptanceKind = "ingest.github"

type resyncDelivery struct {
	Events    []connector.Event `json:"events,omitempty"`
	Container string            `json:"resync,omitempty"`
	Recorded  bool              `json:"recorded,omitempty"`
}

func (d *resyncDelivery) Emit(context.Context, connector.Event) error { return nil }
func (d *resyncDelivery) RequestResync(_ context.Context, container string) error {
	d.Container = container
	return nil
}

// HandlerQueued verifies signatures and normalizes source data before local acceptance.
func (c *Connector) HandlerQueued(factory connector.AcceptanceFactory) http.Handler {
	return c.handler(nil, factory(c.source, AcceptanceKind, c.validateAccepted))
}

// HandlerQueuedSink records ACL obligations through the runtime's local control gate.
func (c *Connector) HandlerQueuedSink(factory connector.AcceptanceFactory, sink connector.Sink) http.Handler {
	return c.handler(sink, factory(c.source, AcceptanceKind, c.validateAccepted))
}

func (c *Connector) validateAccepted(caller string, raw []byte) error {
	if caller != "webhook" {
		return errors.New("invalid webhook caller")
	}
	var d resyncDelivery
	if err := json.Unmarshal(raw, &d); err != nil {
		return fmt.Errorf("decoding webhook: %w", err)
	}
	if d.Container != "" && !slices.Contains(c.repos, d.Container) {
		return errors.New("unconfigured re-sync container")
	}
	for _, ev := range d.Events {
		if ev.Source != c.source {
			return connector.ErrForeignSource
		}
		if !slices.Contains(c.Describe().Kinds, ev.Kind) {
			return connector.ErrUndeclaredKind
		}
		if err := ev.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// ReplayAccepted applies signed source deliveries inside the receipt transaction.
func (c *Connector) ReplayAccepted(ctx context.Context, sink connector.Sink, caller string, raw []byte) (inbox.Outcome, error) {
	if err := c.validateAccepted(caller, raw); err != nil {
		return inbox.Outcome{}, err
	}
	var d resyncDelivery
	if err := json.Unmarshal(raw, &d); err != nil {
		return inbox.Outcome{}, fmt.Errorf("decoding webhook: %w", err)
	}
	if d.Container != "" && !d.Recorded {
		rs, ok := sink.(connector.ResyncRequester)
		if !ok {
			return inbox.Outcome{}, connector.ErrNoResyncStore
		}
		if err := rs.RequestResync(ctx, d.Container); err != nil {
			return inbox.Outcome{}, err
		}
	}
	for _, ev := range d.Events {
		if err := c.emit(ctx, sink, ev); err != nil {
			return inbox.Outcome{}, err
		}
	}
	return inbox.Outcome{Status: inbox.Committed, Code: "stored"}, nil
}

// AccessModel implements [connector.AccessClaimer]. Artifact ids begin with
// their repository's full name.
func (c *Connector) AccessModel() connector.AccessModel { return connector.AccessModel{Placed: true} }

// AcceptedAccess implements [connector.AccessClaimer]. A delivery that owes a
// re-sync makes no claim.
func (c *Connector) AcceptedAccess(caller string, raw []byte) ([]connector.AccessClaim, error) {
	if err := c.validateAccepted(caller, raw); err != nil {
		return nil, err
	}
	var d resyncDelivery
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, fmt.Errorf("decoding webhook: %w", err)
	}
	if d.Container != "" {
		return nil, errors.New("a re-sync makes no access claim")
	}
	return connector.ClaimEvents(d.Events...)
}
