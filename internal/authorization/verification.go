package authorization

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// SourceBoundaryFor returns the immutable capture, including after partial completion.
// A capture made under retired trust does not exist for the current one.
func (a Authority) SourceBoundaryFor(ctx context.Context, id string) (SourceBoundary, error) {
	head, _, err := a.load(ctx)
	if err != nil {
		return SourceBoundary{}, err
	}
	raw, err := a.Backend.LoadState(ctx, "authorization.boundaries", id)
	if err != nil {
		return SourceBoundary{}, err
	}
	if raw.Version == 0 {
		return SourceBoundary{}, inbox.ErrNotFound
	}
	var boundary SourceBoundary
	if err := json.Unmarshal(raw.Data, &boundary); err != nil {
		return SourceBoundary{}, fmt.Errorf("decoding captured source boundary: %w", err)
	}
	if boundary.Stamp.TrustID != head.TrustID {
		return SourceBoundary{}, inbox.ErrNotFound
	}
	if boundary.ID != id || boundary.Stamp.Digest != head.Digest {
		return SourceBoundary{}, ErrUnsafe
	}
	return boundary, nil
}

// VerificationGuard captures quiescent security state before authoritative ACL verification.
// It is completion evidence only and never permits serving under pending fences.
func (a Authority) VerificationGuard(ctx context.Context) (inbox.Change, error) {
	head, version, err := a.load(ctx)
	if err != nil {
		return inbox.Change{}, err
	}
	if len(head.Active) != 0 {
		return inbox.Change{}, ErrUnsafe
	}
	return inbox.Change{Namespace: namespace, Key: key, Expected: version, CheckOnly: true}, nil
}

// CompleteSources retires captured current tokens after the caller's committed ACL verification.
// Any intervening authority change refuses remaining retirement. Exact completed retries are safe.
// Partial completion and uncertain responses retain per-token recovery evidence.
func (a Authority) CompleteSources(ctx context.Context, boundary SourceBoundary, guard inbox.Change, evidence []inbox.Change, ownership uint64) error {
	if guard.Namespace != namespace || guard.Key != key || !guard.CheckOnly || guard.Expected == 0 || len(evidence) == 0 {
		return ErrUnsafe
	}
	stored, err := a.SourceBoundaryFor(ctx, boundary.ID)
	if err != nil {
		return err
	}
	want, _ := json.Marshal(boundary)
	got, _ := json.Marshal(stored)
	if string(want) != string(got) {
		return ErrUnsafe
	}
	for _, source := range stored.Sources {
		head, _, err := a.load(ctx)
		if err != nil {
			return err
		}
		if current, ok := head.Pending[source.Fence.ID]; ok {
			if current != source.Fence {
				return ErrUnsafe
			}
		} else {
			completed, err := a.Backend.LoadState(ctx, "authorization.completed", source.Fence.ID)
			if err != nil {
				return err
			}
			var token Fence
			if json.Unmarshal(completed.Data, &token) != nil || token != source.Fence {
				return ErrUnsafe
			}
			continue
		}
		proof := append([]inbox.Change{guard}, evidence...)
		if err := a.CompleteAdmitted(ctx, source.Fence, proof, ownership); err != nil {
			if errors.Is(err, inbox.ErrConflict) {
				return fmt.Errorf("security state changed during ACL verification: %w", err)
			}
			return err
		}
		guard.Expected++
	}
	return nil
}
