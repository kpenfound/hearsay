package connector

import (
	"context"
	"errors"
	"fmt"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// ReplayAccepted applies source-specific work through a transaction-bound sink.
// A source missing from the loaded configuration remains unresolved.
func (r *Runtime) ReplayAccepted(ctx context.Context, sink Sink, source, caller string, payload []byte) (inbox.Outcome, error) {
	for _, h := range r.conns {
		if h.src.ID != source {
			continue
		}
		replayer, ok := h.conn.(AcceptedReplayer)
		if !ok {
			return inbox.Outcome{}, fmt.Errorf("source %s cannot replay accepted payloads", source)
		}
		return replayer.ReplayAccepted(ctx, NewGate(sink, source, h.conn.Describe(), NewAllowlist(h.src)), caller, payload)
	}
	return inbox.Outcome{}, errors.New("accepted source is not hosted")
}
