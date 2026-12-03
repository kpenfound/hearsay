package authorization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func operationID(env ingress.Envelope) string {
	raw, _ := json.Marshal(env)
	sum := sha256.Sum256(raw)
	return "ingress-" + hex.EncodeToString(sum[:])
}

func securityKind(env ingress.Envelope) Kind {
	var payload struct {
		Kind    connector.Kind    `json:"kind"`
		Deleted bool              `json:"deleted"`
		Events  []connector.Event `json:"events"`
	}
	if json.Unmarshal(env.Payload, &payload) != nil {
		return Policy
	}
	if payload.Deleted || payload.Kind == connector.KindTombstone || payload.Kind == connector.KindDeletion {
		return Deletion
	}
	for _, ev := range payload.Events {
		if ev.Kind == connector.KindTombstone || ev.Kind == connector.KindDeletion {
			return Deletion
		}
	}
	return Ingestion
}

// AdmissionGuard establishes security invalidation before accepting unproven source visibility.
// Conversation ACLs are fixed by the configuration digest; they need only deletion exclusion.
func (a Authority) AdmissionGuard(ctx context.Context, env ingress.Envelope, accept func(context.Context) (inbox.Receipt, error)) (inbox.Receipt, error) {
	var fences []Fence
	if env.Kind != "ingest.conversation" {
		f, err := a.Begin(ctx, operationID(env), env.Source, securityKind(env))
		if err != nil && !errors.Is(err, inbox.ErrFenced) {
			return inbox.Receipt{}, err
		}
		if err == nil {
			fences = append(fences, f)
		}
	}
	allowed := append([]Fence(nil), fences...)
	if control.Admitted(ctx) {
		pending, err := a.Pending(ctx)
		if err != nil {
			return inbox.Receipt{}, err
		}
		for _, fence := range pending {
			if fence.Kind == Deletion && fence.ID != operationID(env) {
				allowed = append(allowed, fence)
			}
		}
	}
	permit, err := a.reserve(ctx, Stamp{}, true, allowed, "accept:"+operationID(env), false)
	if err != nil {
		return inbox.Receipt{}, err
	}
	receipt, err := accept(permit.Context(ctx))
	if err != nil {
		return inbox.Receipt{}, errors.Join(err, uncertain(ctx, permit))
	}
	changes, err := a.acceptedChanges(ctx, fences, ingress.Owner(env.Source, env.Caller), receipt.ID)
	if err != nil {
		return inbox.Receipt{}, err
	}
	if err := confirm(ctx, permit, "", changes...); err != nil {
		return inbox.Receipt{}, err
	}
	return receipt, nil
}

func confirm(ctx context.Context, permit *Permit, acceptedOperation string, changes ...inbox.Change) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return permit.confirm(cleanup, acceptedOperation, changes)
}

func uncertain(ctx context.Context, permit *Permit) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return permit.Uncertain(cleanup)
}

// ReplayGuard holds security exclusion across the real writer commit and durable outcome.
// Failed or uncertain replay retains its reservation for explicit recovery.
func (a Authority) ReplayGuard(ctx context.Context, record inbox.Record, apply func(context.Context) error) error {
	env, err := ingress.Decode(record)
	if err != nil {
		return err
	}
	fences, err := a.Pending(ctx)
	if err != nil {
		return err
	}
	var own []Fence
	for _, f := range fences {
		if f.ID == operationID(env) || (control.Admitted(ctx) && f.Kind == Deletion) {
			own = append(own, f)
		}
	}
	permit, err := a.reserve(ctx, Stamp{}, true, own, "replay:"+record.Receipt.ID, false)
	if err != nil {
		return err
	}
	if err := apply(permit.Context(ctx)); err != nil {
		return errors.Join(err, uncertain(ctx, permit))
	}
	committed, err := a.Backend.LookupReceipt(ctx, record.Owner, record.Receipt.ID)
	if err != nil {
		return fmt.Errorf("checking security replay completion: %w", err)
	}
	if !committed.Outcome.Resolved() {
		return ErrUnsafe
	}
	var ownRecord []Fence
	for _, f := range own {
		if f.ID == operationID(env) {
			ownRecord = append(ownRecord, f)
		}
	}
	changes, err := a.acceptedChanges(ctx, ownRecord, record.Owner, record.Receipt.ID)
	if err != nil {
		return err
	}
	if err := confirm(ctx, permit, "accept:"+operationID(env), changes...); err != nil {
		return err
	}
	return a.Reconcile(ctx)
}

// ResyncAdmission retains a fence even if recording the obligation fails.
// Each invocation has a distinct identity, so an overlapping request cannot clear it.
func (a Authority) ResyncAdmission(ctx context.Context, source, container string, owe func(context.Context) error) error {
	id, err := NewID()
	if err != nil {
		return err
	}
	f, err := a.Begin(ctx, id, source+"/"+container, Resync)
	if err != nil {
		return err
	}
	if err := owe(ctx); err != nil {
		return err
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return fmt.Errorf("encoding resync admission: %w", err)
	}
	_, err = a.Backend.Accept(ctx, inbox.Batch{Changes: []inbox.Change{{Namespace: "authorization.resync", Key: id, Data: raw}}})
	return err
}

// CompleteResync records source completion against the exact durable settled obligation.
// Derived serving remains fenced until its ACL reconciliation is verified.
func (a Authority) CompleteResync(ctx context.Context, source string, settled connector.Resync) error {
	if settled.Owed || settled.Generation == 0 || settled.ResyncedAt.IsZero() {
		return ErrUnsafe
	}
	head, _, err := a.load(ctx)
	if err != nil {
		return err
	}
	for _, f := range head.Pending {
		if f.Kind != Resync || f.Scope != source+"/"+settled.Container || head.Sources[f.ID].Fence == f {
			continue
		}
		armed, err := a.Backend.LoadState(ctx, "authorization.resync", f.ID)
		if err != nil {
			return err
		}
		if armed.Version == 0 {
			continue
		}
		raw, err := a.Backend.LoadState(ctx, "connector.resync", source)
		if err != nil {
			return err
		}
		all := map[string]connector.Resync{}
		if err := json.Unmarshal(raw.Data, &all); err != nil {
			return fmt.Errorf("decoding resync completion: %w", err)
		}
		if all[settled.Container] != settled {
			return ErrUnsafe
		}
		evidence := []inbox.Change{
			{Namespace: "connector.resync", Key: source, Expected: raw.Version, CheckOnly: true},
			{Namespace: "authorization.resync", Key: f.ID, Expected: armed.Version, CheckOnly: true},
		}
		if err := a.sourceComplete(ctx, SourceCompletion{Fence: f, Resync: settled}, evidence); err != nil {
			return err
		}
	}
	return nil
}

type accepted struct {
	Owner   string `json:"owner"`
	Receipt string `json:"receipt"`
}

// Reconcile records positively resolved source receipts without reopening derived serving.
// Source completion, derived ACL reconciliation and deletion have separate boundaries.
func (a Authority) Reconcile(ctx context.Context) error {
	head, _, err := a.load(ctx)
	if err != nil {
		return err
	}
	for _, f := range head.Pending {
		if f.Kind != Ingestion || head.Sources[f.ID].Fence == f {
			continue
		}
		binding, err := a.Backend.LoadState(ctx, "authorization.accepted", f.ID)
		if err != nil {
			return err
		}
		if binding.Version == 0 {
			continue
		}
		var receipt accepted
		if err := json.Unmarshal(binding.Data, &receipt); err != nil {
			return fmt.Errorf("decoding authorization receipt: %w", err)
		}
		record, err := a.Backend.LookupReceipt(ctx, receipt.Owner, receipt.Receipt)
		if err != nil {
			return fmt.Errorf("checking authorization receipt: %w", err)
		}
		if !record.Outcome.Resolved() {
			continue
		}
		err = a.sourceComplete(ctx, SourceCompletion{Fence: f, Receipt: record.Receipt}, []inbox.Change{{Namespace: "authorization.accepted", Key: f.ID, Expected: binding.Version, CheckOnly: true}})
		if errors.Is(err, ErrUnsafe) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (a Authority) acceptedChanges(ctx context.Context, fences []Fence, owner, receipt string) ([]inbox.Change, error) {
	if len(fences) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(accepted{Owner: owner, Receipt: receipt})
	if err != nil {
		return nil, fmt.Errorf("encoding security receipt binding: %w", err)
	}
	existing, err := a.Backend.LoadState(ctx, "authorization.accepted", fences[0].ID)
	if err != nil {
		return nil, err
	}
	if existing.Version != 0 && string(existing.Data) != string(raw) {
		return nil, inbox.ErrConflict
	}
	return []inbox.Change{{Namespace: "authorization.accepted", Key: fences[0].ID, Expected: existing.Version, Data: raw}}, nil
}
