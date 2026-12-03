package authorization

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// DeletionReceipt proves that the exact source deletion receipt has resolved.
// An operator deletion has no source receipt and must supply its own journal proof.
// An abandoned acceptance is proven to have no unresolved receipt, and returns none.
func (a Authority) DeletionReceipt(ctx context.Context, fence Fence) (inbox.Receipt, error) {
	head, _, err := a.load(ctx)
	if err != nil {
		return inbox.Receipt{}, err
	}
	if head.Pending[fence.ID] != fence || fence.Kind != Deletion {
		return inbox.Receipt{}, ErrUnsafe
	}
	binding, err := a.Backend.LoadState(ctx, "authorization.accepted", fence.ID)
	if err != nil {
		return inbox.Receipt{}, err
	}
	var accepted accepted
	if binding.Version == 0 {
		return inbox.Receipt{}, inbox.ErrNotFound
	}
	if err := json.Unmarshal(binding.Data, &accepted); err != nil {
		return inbox.Receipt{}, fmt.Errorf("decoding deletion receipt: %w", err)
	}
	if accepted.Receipt == "" {
		return inbox.Receipt{}, nil
	}
	record, err := a.Backend.LookupReceipt(ctx, accepted.Owner, accepted.Receipt)
	if err != nil {
		return inbox.Receipt{}, err
	}
	if !record.Outcome.Resolved() {
		return inbox.Receipt{}, ErrUnsafe
	}
	return record.Receipt, nil
}
