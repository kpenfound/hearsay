package authorization

import (
	"context"
	"errors"
	"strings"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// AppendAuditAt commits an audit and its original security stamp check atomically.
// A delayed private request cannot append after a deletion or epoch transition.
func (a Authority) AppendAuditAt(ctx context.Context, stamp Stamp, request inbox.AppendRequest) (inbox.Receipt, error) {
	if !strings.HasPrefix(request.Kind, "audit.") || stamp == (Stamp{}) {
		return inbox.Receipt{}, ErrUnsafe
	}
	for {
		head, version, err := a.load(ctx)
		if err != nil {
			return inbox.Receipt{}, err
		}
		if head.Stamp != stamp || len(head.Pending) != 0 {
			return inbox.Receipt{}, ErrUnsafe
		}
		result, err := a.Backend.Accept(ctx, inbox.Batch{Appends: []inbox.AppendRequest{request}, Changes: []inbox.Change{{Namespace: namespace, Key: key, Expected: version, CheckOnly: true}}})
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		if err != nil {
			return inbox.Receipt{}, err
		}
		return result.Receipts[0], nil
	}
}
