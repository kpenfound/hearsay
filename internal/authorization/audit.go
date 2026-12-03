package authorization

import (
	"context"
	"strings"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// AppendAuditAt commits an audit and its original security stamp check atomically.
// A delayed private request cannot append after a deletion or epoch transition.
func (a Authority) AppendAuditAt(ctx context.Context, stamp Stamp, request inbox.AppendRequest) (inbox.Receipt, error) {
	if !strings.HasPrefix(request.Kind, "audit.") || stamp == (Stamp{}) {
		return inbox.Receipt{}, ErrUnsafe
	}
	op := &write{audit: &request, apply: func(s *state) error {
		if s.Stamp != stamp || len(s.Pending) != 0 {
			return ErrUnsafe
		}
		return nil
	}}
	if err := a.write(ctx, op); err != nil {
		return inbox.Receipt{}, err
	}
	return op.receipt, nil
}
