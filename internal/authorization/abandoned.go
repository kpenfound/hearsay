package authorization

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

const (
	acceptOperation = "accept:"
	ingressID       = "ingress-"
	abandonedID     = "abandoned-"
	abandonedBatch  = 32
)

// SettleAbandoned gives every acceptance that ended without binding its fence a
// recovery that needs nothing from its sender. Only the owner's own process decides:
// its appends are durable or absent once they return, and a dead owner's have ended.
// A fence whose record is pending is bound to that record. Any other fence moves to an
// identity of its own, which the next window retires after the same derived
// verification as settled work, and the sender may offer the event again under a
// fresh fence. Nothing retires here, and an acceptance still running is left alone.
func (a Authority) SettleAbandoned(ctx context.Context) error {
	owner := incarnation(a.Backend)
	if owner == "" {
		return nil
	}
	for {
		done, err := a.settleAbandoned(ctx, owner)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		if err != nil || done {
			return err
		}
	}
}

func (a Authority) settleAbandoned(ctx context.Context, owner string) (bool, error) {
	s, version, err := a.load(ctx)
	if err != nil {
		return false, err
	}
	running, ended := map[string]bool{}, map[string][]string{}
	for id, r := range s.Active {
		operation, ok := strings.CutPrefix(r.Operation, acceptOperation)
		switch {
		case !ok:
		case r.Finished && r.Owner == owner:
			ended[operation] = append(ended[operation], id)
		default:
			running[operation] = true
		}
	}
	unbound, more, err := a.unbound(ctx, s, running)
	if err != nil {
		return false, err
	}
	receipts, err := a.acceptedReceipts(ctx, unbound)
	if err != nil {
		return false, err
	}
	var changes []inbox.Change
	changed := false
	for _, f := range unbound {
		binding, found := receipts[f.ID]
		name := f.ID
		if !found {
			if s.Epoch == ^uint64(0) {
				return false, ErrUnsafe
			}
			s.Epoch++
			moved := f
			moved.ID = abandonedID + strings.TrimPrefix(f.ID, ingressID) + "-" + strconv.FormatUint(s.Epoch, 10)
			moved.Epoch = s.Epoch
			delete(s.Pending, f.ID)
			s.Pending[moved.ID] = moved
			name = moved.ID
			if moved.Kind == Deletion {
				s.RedactionEpoch = s.Epoch
			} else {
				if s.Sources == nil {
					s.Sources = map[string]SourceCompletion{}
				}
				s.Sources[moved.ID] = SourceCompletion{Fence: moved}
			}
		}
		raw, err := json.Marshal(binding)
		if err != nil {
			return false, fmt.Errorf("encoding security receipt binding: %w", err)
		}
		changes = append(changes, inbox.Change{Namespace: "authorization.accepted", Key: name, Data: raw})
		changed = true
	}
	waiting := func(operation string) bool {
		return slices.ContainsFunc(more, func(f Fence) bool { return f.ID == operation })
	}
	for operation, ids := range ended {
		if running[operation] || waiting(operation) {
			continue
		}
		for _, id := range ids {
			delete(s.Active, id)
			changed = true
		}
	}
	if changed {
		if err := a.save(ctx, version, s, changes); err != nil {
			return false, err
		}
	}
	return len(more) == 0, nil
}

func (a Authority) unbound(ctx context.Context, s state, running map[string]bool) (batch, more []Fence, err error) {
	for _, f := range s.Pending {
		if (f.Kind != Ingestion && f.Kind != Deletion) || !strings.HasPrefix(f.ID, ingressID) || s.Sources[f.ID].Fence == f || running[f.ID] {
			continue
		}
		binding, err := a.Backend.LoadState(ctx, "authorization.accepted", f.ID)
		if err != nil {
			return nil, nil, fmt.Errorf("loading accepted source work: %w", err)
		}
		switch {
		case binding.Version != 0:
		case len(batch) < abandonedBatch:
			batch = append(batch, f)
		default:
			more = append(more, f)
		}
	}
	return batch, more, nil
}

func (a Authority) acceptedReceipts(ctx context.Context, fences []Fence) (map[string]accepted, error) {
	found := map[string]accepted{}
	if len(fences) == 0 {
		return found, nil
	}
	wanted := map[string]bool{}
	for _, f := range fences {
		wanted[f.ID] = true
	}
	stats, err := a.Backend.Stats(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading accepted sequence: %w", err)
	}
	var after uint64
	for {
		records, err := a.Backend.PendingThrough(ctx, stats.Sequence, after, 128)
		if err != nil {
			return nil, fmt.Errorf("reading accepted source work: %w", err)
		}
		if len(records) == 0 {
			return found, nil
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if !strings.HasPrefix(record.Kind, "ingest.") {
				continue
			}
			env, err := ingress.Decode(record)
			if err != nil {
				return nil, err
			}
			if id := operationID(env); wanted[id] {
				found[id] = accepted{Owner: record.Owner, Receipt: record.Receipt.ID}
			}
		}
	}
}
