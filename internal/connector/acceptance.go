package connector

import (
	"context"
	"net/http"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Acceptance validates and durably queues authenticated source work without Postgres.
type Acceptance interface {
	Accept(ctx context.Context, caller, identity string, payload []byte) (inbox.Receipt, error)
	Lookup(ctx context.Context, caller, receipt string) (inbox.Record, error)
}

// AcceptanceFactory binds a queue to a source, payload kind and immediate validator.
// The caller is an identity established by the source's authentication boundary.
type AcceptanceFactory func(source, kind string, validate func(string, []byte) error) Acceptance

// QueuedPusher serves durable acceptance and authenticated receipt lookup.
type QueuedPusher interface {
	HandlerQueued(AcceptanceFactory) http.Handler
}

// QueuedControlPusher records durable source obligations before acknowledging a delivery.
type QueuedControlPusher interface {
	HandlerQueuedSink(AcceptanceFactory, Sink) http.Handler
}

// AcceptedReplayer applies one accepted source payload inside the replay transaction.
type AcceptedReplayer interface {
	ReplayAccepted(context.Context, Sink, string, []byte) (inbox.Outcome, error)
}
