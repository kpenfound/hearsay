package authorization

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// SourceCompletion records positively settled source work, never derived ACL safety.
type SourceCompletion struct {
	Fence   Fence            `json:"fence"`
	Receipt inbox.Receipt    `json:"receipt,omitempty"`
	Resync  connector.Resync `json:"resync,omitempty"`
}

// SourceBoundary captures exact source obligations before derived reconciliation.
// Its stamp and source outcomes do not authorize reads or fence retirement.
type SourceBoundary struct {
	ID      string             `json:"id"`
	Stamp   Stamp              `json:"stamp"`
	Sources []SourceCompletion `json:"sources"`
}

func (a Authority) sourceComplete(ctx context.Context, completion SourceCompletion, evidence []inbox.Change) error {
	for {
		head, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		f := completion.Fence
		if head.Pending[f.ID] != f {
			return ErrUnsafe
		}
		if head.Sources[f.ID].Fence == f {
			return nil
		}
		if head.Sources == nil {
			head.Sources = map[string]SourceCompletion{}
		}
		head.Sources[f.ID] = completion
		err = a.save(ctx, version, head, evidence)
		if !errors.Is(err, inbox.ErrConflict) {
			return err
		}
		for _, proof := range evidence {
			current, readErr := a.Backend.LoadState(ctx, proof.Namespace, proof.Key)
			if readErr != nil {
				return readErr
			}
			if current.Version != proof.Expected {
				return fmt.Errorf("source completion evidence changed: %w", err)
			}
		}
	}
}

func (a Authority) earlier(ctx context.Context, completions []SourceCompletion) (func(SourceCompletion) bool, error) {
	var through uint64
	for _, c := range completions {
		through = max(through, c.Fence.Through)
	}
	oldest := map[string]uint64{}
	var after uint64
	for through > after {
		records, err := a.Backend.PendingThrough(ctx, through, after, 128)
		if err != nil {
			return nil, fmt.Errorf("reading earlier source work: %w", err)
		}
		if len(records) == 0 {
			break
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
			if _, ok := oldest[env.Source]; !ok {
				oldest[env.Source] = record.Receipt.Sequence
			}
		}
	}
	return func(c SourceCompletion) bool {
		source, _, _ := strings.Cut(c.Fence.Scope, "/")
		first, ok := oldest[source]
		return ok && first <= c.Fence.Through
	}, nil
}

// SourceCompletions lists still-pending obligations whose source work has settled,
// together with every record of that source accepted before them.
// Callers must select work belonging to their admitted ingestion/source boundary.
func (a Authority) SourceCompletions(ctx context.Context) ([]SourceCompletion, error) {
	head, _, err := a.load(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]SourceCompletion, 0, len(head.Sources))
	for id, completion := range head.Sources {
		if head.Pending[id] != completion.Fence {
			return nil, ErrUnsafe
		}
		out = append(out, completion)
	}
	earlier, err := a.earlier(ctx, out)
	if err != nil {
		return nil, err
	}
	out = slices.DeleteFunc(out, earlier)
	slices.SortFunc(out, func(a, b SourceCompletion) int { return strings.Compare(a.Fence.ID, b.Fence.ID) })
	return out, nil
}

// CaptureSources durably captures selected settled tokens before derived processing.
// Reusing an identity returns the same boundary; changing its selected tokens is refused.
// A boundary captured under retired trust proves nothing and is captured again.
// Pending deletion, failed acceptance and uncompleted source work cannot be captured.
func (a Authority) CaptureSources(ctx context.Context, id string, fences []Fence) (SourceBoundary, error) {
	if id == "" {
		return SourceBoundary{}, inbox.ErrInvalid
	}
	fences = slices.Clone(fences)
	slices.SortFunc(fences, func(a, b Fence) int { return strings.Compare(a.ID, b.ID) })
	for i := 1; i < len(fences); i++ {
		if fences[i-1].ID == fences[i].ID {
			return SourceBoundary{}, inbox.ErrInvalid
		}
	}
	for {
		head, version, err := a.load(ctx)
		if err != nil {
			return SourceBoundary{}, err
		}
		raw, err := a.Backend.LoadState(ctx, "authorization.boundaries", id)
		if err != nil {
			return SourceBoundary{}, err
		}
		var prior SourceBoundary
		if raw.Version != 0 {
			if err := json.Unmarshal(raw.Data, &prior); err != nil {
				return SourceBoundary{}, fmt.Errorf("decoding security boundary: %w", err)
			}
		}
		if raw.Version != 0 && prior.Stamp.TrustID == head.TrustID {
			if prior.ID != id || prior.Stamp.Digest != head.Digest || len(prior.Sources) != len(fences) {
				return SourceBoundary{}, inbox.ErrConflict
			}
			for i, completion := range prior.Sources {
				if completion.Fence != fences[i] {
					return SourceBoundary{}, inbox.ErrConflict
				}
			}
			return prior, nil
		}
		if len(head.Active) != 0 {
			return SourceBoundary{}, ErrUnsafe
		}
		boundary := SourceBoundary{ID: id, Stamp: head.Stamp, Sources: make([]SourceCompletion, 0, len(fences))}
		for _, f := range fences {
			completion, ok := head.Sources[f.ID]
			if !ok || completion.Fence != f || head.Pending[f.ID] != f || (f.Kind != Ingestion && f.Kind != Resync) {
				return SourceBoundary{}, ErrUnsafe
			}
			boundary.Sources = append(boundary.Sources, completion)
		}
		earlier, err := a.earlier(ctx, boundary.Sources)
		if err != nil {
			return SourceBoundary{}, err
		}
		if slices.ContainsFunc(boundary.Sources, earlier) {
			return SourceBoundary{}, ErrUnsafe
		}
		data, err := json.Marshal(boundary)
		if err != nil {
			return SourceBoundary{}, fmt.Errorf("encoding security boundary: %w", err)
		}
		_, err = a.Backend.Accept(ctx, inbox.Batch{Changes: []inbox.Change{
			{Namespace: namespace, Key: key, Expected: version, CheckOnly: true},
			{Namespace: "authorization.boundaries", Key: id, Expected: raw.Version, Data: data},
		}})
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		return boundary, err
	}
}
