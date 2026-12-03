package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Checkpoint is a durable poll, stream or backfill position with its acceptance barrier.
type Checkpoint struct {
	Cursor          string `json:"cursor"`
	Done            bool   `json:"done"`
	Events          int64  `json:"events"`
	AcceptedThrough uint64 `json:"accepted_through"`
}

// Resync is a conditional re-sync obligation. Consumers compare its state version on every update.
type Resync struct {
	Generation uint64     `json:"generation"`
	Owed       bool       `json:"owed"`
	Checkpoint Checkpoint `json:"checkpoint"`
	FinishedAt time.Time  `json:"finished_at,omitempty"`
}

// Versioned associates a decoded coordination value with its durable compare-and-swap version.
type Versioned[T any] struct {
	Version uint64
	Value   T
}

// Read decodes a checkpoint or control message; absent state has version zero.
func Read[T any](ctx context.Context, backend inbox.Backend, namespace, key string) (Versioned[T], error) {
	state, err := backend.LoadState(ctx, namespace, key)
	if err != nil {
		return Versioned[T]{}, err
	}
	return decodeState[T](state)
}

// Wait receives a later durable control message and survives a missed notification or reconnect.
func Wait[T any](ctx context.Context, backend inbox.Backend, namespace, key string, after uint64) (Versioned[T], error) {
	state, err := backend.WaitState(ctx, namespace, key, after)
	if err != nil {
		return Versioned[T]{}, err
	}
	return decodeState[T](state)
}

func decodeState[T any](state inbox.State) (Versioned[T], error) {
	out := Versioned[T]{Version: state.Version}
	if state.Version != 0 {
		if err := json.Unmarshal(state.Data, &out.Value); err != nil {
			return out, fmt.Errorf("decoding control state: %w", err)
		}
	}
	return out, nil
}

// Change encodes a typed message for a transactional checkpoint or coordination update.
func Change[T any](namespace, key string, expected uint64, value T) (inbox.Change, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return inbox.Change{}, fmt.Errorf("encoding control state: %w", err)
	}
	return inbox.Change{Namespace: namespace, Key: key, Expected: expected, Data: data}, nil
}

// Put conditionally writes a message and recognizes an identical retry after a lost response.
// A nonzero fence is checked by the owner in the committing transaction.
func Put[T any](ctx context.Context, backend inbox.Backend, namespace, key string, expected, fence uint64, value T) (uint64, error) {
	change, err := Change(namespace, key, expected, value)
	if err != nil {
		return 0, err
	}
	result, err := backend.Accept(ctx, inbox.Batch{Changes: []inbox.Change{change}, Fence: fence})
	if err == nil {
		return result.Versions[0], nil
	}
	if !errors.Is(err, inbox.ErrConflict) {
		return 0, err
	}
	current, readErr := backend.LoadState(ctx, namespace, key)
	if readErr != nil {
		return 0, readErr
	}
	if expected != ^uint64(0) && current.Version == expected+1 && bytes.Equal(current.Data, change.Data) {
		return current.Version, nil
	}
	return 0, err
}
