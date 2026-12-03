// Package ingress provides database-free acceptance and ordered transactional replay.
package ingress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// EventKind identifies a fully normalized source event.
const EventKind = "ingest.event"

// Envelope keeps authenticated attribution with the accepted source payload.
type Envelope struct {
	Kind     string          `json:"kind,omitempty"`
	Identity string          `json:"identity,omitempty"`
	Source   string          `json:"source"`
	Caller   string          `json:"caller"`
	Payload  json.RawMessage `json:"payload"`
}

// AdmissionGuard fences security-sensitive acceptance through the local commit.
// Implementations must use trusted local state and perform no Postgres operation.
type AdmissionGuard func(context.Context, Envelope, func(context.Context) (inbox.Receipt, error)) (inbox.Receipt, error)

// Adapter binds durable acceptance to one source and payload validator.
type Adapter struct {
	Backend  inbox.Backend
	Source   string
	Kind     string
	Validate func(string, []byte) error
	Guard    AdmissionGuard
}

// Factory supplies source-specific queues over the same durable boundary.
func Factory(backend inbox.Backend, guard AdmissionGuard) connector.AcceptanceFactory {
	return func(source, kind string, validate func(string, []byte) error) connector.Acceptance {
		return &Adapter{Backend: backend, Source: source, Kind: kind, Validate: validate, Guard: guard}
	}
}

// Owner scopes receipt and acceptance identity to both source and authenticated caller.
func Owner(source, caller string) string {
	raw, _ := json.Marshal([]string{source, caller})
	sum := sha256.Sum256(raw)
	return "ingest:" + hex.EncodeToString(sum[:])
}

// Accept returns only after the local durable transaction commits.
func (a *Adapter) Accept(ctx context.Context, caller, identity string, payload []byte) (inbox.Receipt, error) {
	if caller == "" || a.Source == "" || !strings.HasPrefix(a.Kind, "ingest.") || a.Validate == nil {
		return inbox.Receipt{}, fmt.Errorf("accepting source work: %w", inbox.ErrInvalid)
	}
	if err := a.Validate(caller, payload); err != nil {
		return inbox.Receipt{}, fmt.Errorf("validating source work: %w", err)
	}
	raw, err := json.Marshal(Envelope{Kind: a.Kind, Identity: identity, Source: a.Source, Caller: caller, Payload: payload})
	if err != nil {
		return inbox.Receipt{}, fmt.Errorf("encoding source work: %w", err)
	}
	if a.Backend == nil {
		return inbox.Receipt{}, fmt.Errorf("queuing source work: %w", inbox.ErrStorage)
	}
	appendWork := func(ctx context.Context) (inbox.Receipt, error) {
		return Append(ctx, a.Backend, inbox.AppendRequest{Kind: a.Kind, Identity: identity, Owner: Owner(a.Source, caller), Payload: raw})
	}
	var receipt inbox.Receipt
	if a.Guard != nil {
		receipt, err = a.Guard(ctx, Envelope{Kind: a.Kind, Identity: identity, Source: a.Source, Caller: caller, Payload: payload}, appendWork)
	} else {
		receipt, err = appendWork(ctx)
	}
	if err != nil {
		return inbox.Receipt{}, fmt.Errorf("queuing source work: %w", err)
	}
	return receipt, nil
}

type conditionKey struct{}

// WithCondition makes [Append] commit only while a local state version holds. A
// guard whose decision rests on that state sets it for the acceptance it admits.
func WithCondition(ctx context.Context, condition inbox.Change) context.Context {
	condition.CheckOnly, condition.Data = true, nil
	return context.WithValue(ctx, conditionKey{}, condition)
}

// Append commits one record under the guard's condition. A condition that no longer
// holds refuses with [inbox.ErrConflict] and commits nothing.
func Append(ctx context.Context, backend inbox.Backend, request inbox.AppendRequest) (inbox.Receipt, error) {
	condition, ok := ctx.Value(conditionKey{}).(inbox.Change)
	if !ok {
		return backend.Append(ctx, request)
	}
	result, err := backend.Accept(ctx, inbox.Batch{Appends: []inbox.AppendRequest{request}, Changes: []inbox.Change{condition}})
	if err != nil {
		return inbox.Receipt{}, err
	}
	return result.Receipts[0], nil
}

// Lookup returns only this caller's receipt in this source and payload kind.
func (a *Adapter) Lookup(ctx context.Context, caller, receipt string) (inbox.Record, error) {
	if a.Backend == nil {
		return inbox.Record{}, fmt.Errorf("looking up source receipt: %w", inbox.ErrStorage)
	}
	record, err := a.Backend.LookupReceipt(ctx, Owner(a.Source, caller), receipt)
	if err != nil {
		return inbox.Record{}, fmt.Errorf("looking up source receipt: %w", err)
	}
	if caller == "" || record.Kind != a.Kind {
		return inbox.Record{}, fmt.Errorf("looking up source receipt: %w", inbox.ErrNotFound)
	}
	return record, nil
}

// Events validates normalized events and source authorization before durable acceptance.
// authorize must check the authenticated caller without accessing Postgres.
func Events(backend inbox.Backend, src connector.SourceConfig, desc connector.Descriptor, authorize func(string) error) *Adapter {
	allow := connector.NewAllowlist(src)
	return &Adapter{Backend: backend, Source: src.ID, Kind: EventKind, Validate: func(caller string, raw []byte) error {
		if authorize == nil {
			return fmt.Errorf("authorizing event: %w", inbox.ErrInvalid)
		}
		if err := authorize(caller); err != nil {
			return err
		}
		var ev connector.Event
		if err := json.Unmarshal(raw, &ev); err != nil {
			return fmt.Errorf("decoding event: %w", err)
		}
		if err := ev.Validate(); err != nil {
			return err
		}
		if ev.Source != src.ID {
			return connector.ErrForeignSource
		}
		if !slices.Contains(desc.Kinds, ev.Kind) {
			return connector.ErrUndeclaredKind
		}
		if !allow.Allows(src.ID, ev.Payload.Container.NativeID) {
			return fmt.Errorf("container is not allowed: %w", inbox.ErrInvalid)
		}
		return nil
	}}
}

// Decode verifies the persisted envelope's attribution before replay.
func Decode(record inbox.Record) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(record.Payload, &env); err != nil {
		return Envelope{}, fmt.Errorf("decoding accepted work: %w", err)
	}
	if env.Source == "" || env.Caller == "" || record.Owner != Owner(env.Source, env.Caller) {
		return Envelope{}, errors.New("accepted work has invalid attribution")
	}
	if env.Kind == "" {
		env.Kind = record.Kind
	}
	if env.Identity == "" {
		env.Identity = record.Identity
	}
	return env, nil
}
