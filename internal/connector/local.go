package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// LocalCursors keeps source and live-poll checkpoints on the durable control boundary.
type LocalCursors struct{ Backend inbox.Backend }

// Load implements CursorStore without Postgres.
func (s LocalCursors) Load(ctx context.Context, source string) (BackfillState, error) {
	var out BackfillState
	_, err := loadLocal(ctx, s.Backend, "connector.cursor", source, &out)
	return out, err
}

// Save implements CursorStore after the source's emissions have been accepted.
func (s LocalCursors) Save(ctx context.Context, source string, next BackfillState) error {
	if err := next.Cursor.Validate(); err != nil {
		return err
	}
	return updateLocal(ctx, s.Backend, "connector.cursor", source, func(_ []byte) ([]byte, bool, error) {
		raw, err := json.Marshal(next)
		return raw, true, err
	})
}

// LocalResyncs keeps versioned ACL obligations on the durable control boundary.
type LocalResyncs struct{ Backend inbox.Backend }

type resyncState map[string]Resync

// Owe restarts a container walk and increments its generation durably.
func (s LocalResyncs) Owe(ctx context.Context, source, container string) error {
	return s.update(ctx, source, func(all resyncState) bool {
		r := all[container]
		r.Container, r.Cursor, r.Owed = container, "", true
		r.Generation++
		all[container] = r
		return true
	})
}

// Resyncs returns the source's durable obligations and completion evidence.
func (s LocalResyncs) Resyncs(ctx context.Context, source string) ([]Resync, error) {
	all := resyncState{}
	if _, err := loadLocal(ctx, s.Backend, "connector.resync", source, &all); err != nil {
		return nil, err
	}
	out := make([]Resync, 0, len(all))
	for _, r := range all {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Resync) int { return strings.Compare(a.Container, b.Container) })
	return out, nil
}

// Save advances only the generation whose emissions were accepted.
func (s LocalResyncs) Save(ctx context.Context, source string, walk Resync) error {
	if err := walk.Cursor.Validate(); err != nil {
		return err
	}
	return s.update(ctx, source, func(all resyncState) bool {
		r := all[walk.Container]
		if !r.Owed || r.Generation != walk.Generation {
			return false
		}
		r.Cursor = walk.Cursor
		all[walk.Container] = r
		return true
	})
}

// Finish clears only the obligation actually completed.
func (s LocalResyncs) Finish(ctx context.Context, source string, walk Resync) (bool, error) {
	finished := false
	err := s.update(ctx, source, func(all resyncState) bool {
		r, ok := all[walk.Container]
		finished = !ok || r.Generation == walk.Generation
		if !ok || !finished || !r.Owed {
			return false
		}
		r.Cursor, r.Owed, r.ResyncedAt = "", false, time.Now().UTC()
		all[walk.Container] = r
		return true
	})
	return finished, err
}

func (s LocalResyncs) update(ctx context.Context, source string, change func(resyncState) bool) error {
	return updateLocal(ctx, s.Backend, "connector.resync", source, func(raw []byte) ([]byte, bool, error) {
		all := resyncState{}
		if len(raw) != 0 {
			if err := json.Unmarshal(raw, &all); err != nil {
				return nil, false, fmt.Errorf("decoding re-sync state: %w", err)
			}
		}
		if !change(all) {
			return nil, false, nil
		}
		raw, err := json.Marshal(all)
		return raw, true, err
	})
}

func loadLocal(ctx context.Context, backend inbox.Backend, namespace, key string, out any) (inbox.State, error) {
	state, err := backend.LoadState(ctx, namespace, key)
	if errors.Is(err, inbox.ErrNotFound) {
		return inbox.State{}, nil
	}
	if err != nil {
		return inbox.State{}, fmt.Errorf("loading source state: %w", err)
	}
	if out != nil && state.Version != 0 {
		if err := json.Unmarshal(state.Data, out); err != nil {
			return inbox.State{}, fmt.Errorf("decoding source state: %w", err)
		}
	}
	return state, nil
}

func updateLocal(ctx context.Context, backend inbox.Backend, namespace, key string, change func([]byte) ([]byte, bool, error)) error {
	for {
		state, err := loadLocal(ctx, backend, namespace, key, nil)
		if err != nil {
			return err
		}
		raw, changed, err := change(state.Data)
		if err != nil || !changed {
			return err
		}
		_, err = backend.Accept(ctx, inbox.Batch{Changes: []inbox.Change{{Namespace: namespace, Key: key, Expected: state.Version, Data: raw}}})
		if errors.Is(err, inbox.ErrConflict) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			return fmt.Errorf("saving source state: %w", err)
		}
		return nil
	}
}
