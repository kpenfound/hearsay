// Package authorization fences serving and mutation against durable security epochs.
package authorization

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kpenfound/hearsay/internal/inbox"
)

const namespace = "authorization"
const key = "authority"

// ErrUnsafe means that current authorization cannot be established.
var ErrUnsafe = errors.New("authorization is unavailable or fenced")

// Kind identifies the evidence needed to retire a security fence.
type Kind string

// Security mutation kinds have independent completion lifecycles.
const (
	Ingestion  Kind = "ingestion"
	Resync     Kind = "resync"
	Deletion   Kind = "deletion"
	Policy     Kind = "policy"
	Processing Kind = "processing"
)

// Fence is a durable security obligation; its token cannot be reused after completion.
type Fence struct {
	ID    string `json:"id"`
	Scope string `json:"scope"`
	Kind  Kind   `json:"kind"`
	Epoch uint64 `json:"epoch"`
}

// Stamp binds a result to trusted configuration and security state, never content freshness.
type Stamp struct {
	TrustID string `json:"trust_id"`
	Epoch   uint64 `json:"epoch"`
	Digest  string `json:"digest"`
	// RedactionEpoch retains deletion/policy invalidation across missed notifications.
	RedactionEpoch uint64 `json:"redaction_epoch,omitempty"`
}

type reservation struct {
	Mutation  bool   `json:"mutation"`
	Operation string `json:"operation,omitempty"`
	Finished  bool   `json:"finished,omitempty"`
}

type state struct {
	Stamp
	Pending map[string]Fence            `json:"pending"`
	Active  map[string]reservation      `json:"active"`
	Sources map[string]SourceCompletion `json:"sources,omitempty"`
}

// Authority uses only the sole durable owner or its authenticated private client.
type Authority struct {
	Backend   inbox.Backend
	Digest    string
	SourceIDs []string
}

// Initialize fences retained pending security work before establishing serving trust.
// A retained configuration mismatch refuses startup.
func (a Authority) Initialize(ctx context.Context) error {
	if a.Digest == "" || a.Backend == nil {
		return ErrUnsafe
	}
	for {
		raw, err := a.Backend.LoadState(ctx, namespace, key)
		if err != nil {
			return fmt.Errorf("loading authorization: %w", err)
		}
		if raw.Version != 0 {
			_, _, err = a.load(ctx)
			if err != nil {
				return err
			}
			return a.bootstrap(ctx)
		}
		trustID, err := NewID()
		if err != nil {
			return err
		}
		s := state{Stamp: Stamp{Epoch: 1, Digest: a.Digest, TrustID: trustID}, Pending: map[string]Fence{"bootstrap": {ID: "bootstrap", Scope: "*", Kind: Policy, Epoch: 1}}, Active: map[string]reservation{}}
		err = a.save(ctx, raw.Version, s, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		if err != nil {
			return err
		}
		return a.bootstrap(ctx)
	}
}

func (a Authority) load(ctx context.Context) (state, uint64, error) {
	if a.Backend == nil || a.Digest == "" {
		return state{}, 0, ErrUnsafe
	}
	raw, err := a.Backend.LoadState(ctx, namespace, key)
	if err != nil {
		return state{}, 0, fmt.Errorf("loading authorization: %w", err)
	}
	var s state
	if raw.Version == 0 {
		return s, 0, ErrUnsafe
	}
	if err := json.Unmarshal(raw.Data, &s); err != nil {
		return s, 0, fmt.Errorf("decoding authorization: %w", err)
	}
	if s.Epoch == 0 || s.TrustID == "" || s.Digest != a.Digest || s.Pending == nil || s.Active == nil {
		return s, 0, ErrUnsafe
	}
	return s, raw.Version, nil
}

func (a Authority) save(ctx context.Context, version uint64, s state, changes []inbox.Change) error {
	return a.saveAdmitted(ctx, version, s, changes, 0)
}

func (a Authority) saveAdmitted(ctx context.Context, version uint64, s state, changes []inbox.Change, ownership uint64) error {
	data, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("encoding authorization: %w", err)
	}
	changes = append(changes, inbox.Change{Namespace: namespace, Key: key, Expected: version, Data: data})
	_, err = a.Backend.Accept(ctx, inbox.Batch{Fence: ownership, Changes: changes})
	if err != nil {
		return fmt.Errorf("saving authorization: %w", err)
	}
	return nil
}

// Snapshot refuses pending security changes, including before authoritative fallback.
func (a Authority) Snapshot(ctx context.Context) (Stamp, error) {
	s, _, err := a.load(ctx)
	if err != nil {
		return Stamp{}, err
	}
	if len(s.Pending) != 0 {
		return Stamp{}, ErrUnsafe
	}
	return s.Stamp, nil
}

// Wait returns a durable epoch change. Its result is an eviction signal, never a grant.
func (a Authority) Wait(ctx context.Context, after Stamp) (Stamp, error) {
	for {
		s, version, err := a.load(ctx)
		if err != nil {
			return Stamp{}, err
		}
		if s.Stamp != after {
			return s.Stamp, nil
		}
		if _, err := a.Backend.WaitState(ctx, namespace, key, version); err != nil {
			return Stamp{}, fmt.Errorf("waiting for authorization: %w", err)
		}
	}
}

// Begin closes admission before waiting for existing publications and mutations.
// An interrupted wait leaves the fence durable. Retry with the same ID.
func (a Authority) Begin(ctx context.Context, id, scope string, kind Kind) (Fence, error) {
	if id == "" || scope == "" || (kind != Ingestion && kind != Resync && kind != Deletion && kind != Policy && kind != Processing) {
		return Fence{}, inbox.ErrInvalid
	}
	var fence Fence
	for {
		s, version, err := a.load(ctx)
		if err != nil {
			return Fence{}, err
		}
		if kind == Deletion {
			for _, pending := range s.Pending {
				if pending.Kind == Policy {
					return Fence{}, ErrUnsafe
				}
			}
		}
		if existing, ok := s.Pending[id]; ok {
			if existing.Scope != scope || existing.Kind != kind {
				return Fence{}, inbox.ErrConflict
			}
			fence = existing
			break
		}
		prior, err := a.Backend.LoadState(ctx, "authorization.completed", id)
		if err != nil {
			return Fence{}, fmt.Errorf("checking security operation: %w", err)
		}
		if prior.Version != 0 {
			return Fence{}, inbox.ErrFenced
		}
		if s.Epoch == ^uint64(0) {
			return Fence{}, ErrUnsafe
		}
		s.Epoch++
		if kind == Deletion || kind == Policy {
			s.RedactionEpoch = s.Epoch
		}
		fence = Fence{ID: id, Scope: scope, Kind: kind, Epoch: s.Epoch}
		s.Pending[id] = fence
		err = a.save(ctx, version, s, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		if err != nil {
			return Fence{}, err
		}
		break
	}
	if err := a.quiesce(ctx, kind == Deletion || kind == Policy, "accept:"+id); err != nil {
		return fence, err
	}
	return fence, nil
}

type heldKey struct{}

// Quiesce waits for every previously admitted transmission or mutation.
// Reservations never expire; a partition or process crash cannot establish completion.
func (a Authority) Quiesce(ctx context.Context) error { return a.quiesce(ctx, true, "") }

func (a Authority) quiesce(ctx context.Context, mutations bool, retry string) error {
	held, _ := ctx.Value(heldKey{}).(string)
	for {
		s, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		busy := false
		for id, r := range s.Active {
			if id == held || (r.Finished && retry != "" && r.Operation == retry) {
				continue
			}
			if mutations || !r.Mutation {
				busy = true
				break
			}
		}
		if !busy {
			return nil
		}
		if _, err := a.Backend.WaitState(ctx, namespace, key, version); err != nil {
			return fmt.Errorf("draining authorization reservations: %w", err)
		}
	}
}

// Permit retains publication exclusion through the actual transmission or mutation completion.
type Permit struct {
	authority Authority
	id        string
}

// Publish atomically checks the response's authority and reserves its transmission.
func (a Authority) Publish(ctx context.Context, stamp Stamp) (*Permit, error) {
	return a.reserve(ctx, stamp, false, nil, "", false)
}

// Mutate excludes concurrent effective deletion until replay and local completion finish.
// Pending deletion or policy fences refuse all ordinary replay.
func (a Authority) Mutate(ctx context.Context) (*Permit, error) {
	return a.reserve(ctx, Stamp{}, true, nil, "", false)
}

// MutateAt admits a delayed audit or projection write only under its original current stamp.
// Hold the permit through confirmed local append or authoritative commit; deletion drains it.
func (a Authority) MutateAt(ctx context.Context, stamp Stamp) (*Permit, error) {
	if stamp == (Stamp{}) {
		return nil, ErrUnsafe
	}
	return a.reserve(ctx, stamp, true, nil, "", false)
}

// MutateUnder admits cleanup or replay belonging to the specified security fences.
func (a Authority) MutateUnder(ctx context.Context, fences ...Fence) (*Permit, error) {
	return a.reserve(ctx, Stamp{}, true, fences, "", false)
}

func (a Authority) reserve(ctx context.Context, stamp Stamp, mutation bool, fences []Fence, operation string, deletionResult bool) (*Permit, error) {
	id, err := NewID()
	if err != nil {
		return nil, err
	}
	for {
		s, version, err := a.load(ctx)
		if err != nil {
			return nil, err
		}
		if !mutation {
			if s.Stamp != stamp {
				return nil, ErrUnsafe
			}
			for _, f := range s.Pending {
				if !deletionResult || f.Kind != Deletion {
					return nil, ErrUnsafe
				}
			}
		} else {
			if stamp != (Stamp{}) && (s.Stamp != stamp || len(s.Pending) != 0) {
				return nil, ErrUnsafe
			}
			for _, own := range fences {
				if current, ok := s.Pending[own.ID]; !ok || current != own {
					return nil, ErrUnsafe
				}
			}
			for _, f := range s.Pending {
				if f.Kind != Deletion && f.Kind != Policy {
					continue
				}
				allowed := false
				for _, own := range fences {
					if own == f {
						allowed = true
					}
				}
				if !allowed {
					return nil, ErrUnsafe
				}
			}
		}
		s.Active[id] = reservation{Mutation: mutation, Operation: operation}
		err = a.save(ctx, version, s, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return &Permit{authority: a, id: id}, nil
	}
}

// Context marks nested security admission as part of this mutation.
func (p *Permit) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, heldKey{}, p.id)
}

// Release reports known completion. It must follow transmission or confirmed transaction completion.
func (p *Permit) Release(ctx context.Context) error {
	for {
		s, version, err := p.authority.load(ctx)
		if err != nil {
			return err
		}
		if _, ok := s.Active[p.id]; !ok {
			return nil
		}
		delete(s.Active, p.id)
		err = p.authority.save(ctx, version, s, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		return err
	}
}

// Uncertain records that the synchronous callback returned without proving its transaction outcome.
func (p *Permit) Uncertain(ctx context.Context) error {
	for {
		s, version, err := p.authority.load(ctx)
		if err != nil {
			return err
		}
		r, ok := s.Active[p.id]
		if !ok {
			return ErrUnsafe
		}
		r.Finished = true
		s.Active[p.id] = r
		err = p.authority.save(ctx, version, s, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		return err
	}
}

func (p *Permit) confirm(ctx context.Context, acceptedOperation string, changes []inbox.Change) error {
	for {
		s, version, err := p.authority.load(ctx)
		if err != nil {
			return err
		}
		own, ok := s.Active[p.id]
		if !ok {
			return ErrUnsafe
		}
		for id, r := range s.Active {
			if id == p.id || (r.Finished && r.Operation != "" && (r.Operation == own.Operation || r.Operation == acceptedOperation)) {
				delete(s.Active, id)
			}
		}
		err = p.authority.save(ctx, version, s, changes)
		if errors.Is(err, inbox.ErrConflict) {
			for i, change := range changes {
				current, readErr := p.authority.Backend.LoadState(ctx, change.Namespace, change.Key)
				if readErr != nil {
					return readErr
				}
				if current.Version != change.Expected && !bytes.Equal(current.Data, change.Data) {
					return err
				}
				changes[i].Expected = current.Version
			}
			continue
		}
		return err
	}
}

// Pending returns durable recovery obligations without payloads or grants.
func (a Authority) Pending(ctx context.Context) ([]Fence, error) {
	s, _, err := a.load(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Fence, 0, len(s.Pending))
	for _, f := range s.Pending {
		out = append(out, f)
	}
	return out, nil
}

// Complete retires exactly one fence with atomically checked durable evidence.
// The caller owns the proof that cleanup/ACL reconciliation is committed.
// A content generation, callback return, timer or broadcast is not evidence.
func (a Authority) Complete(ctx context.Context, fence Fence, evidence []inbox.Change) error {
	return a.CompleteAdmitted(ctx, fence, evidence, 0)
}

// CompleteAdmitted also atomically requires the current coordinated ownership fence.
func (a Authority) CompleteAdmitted(ctx context.Context, fence Fence, evidence []inbox.Change, ownership uint64) error {
	if len(evidence) == 0 {
		return ErrUnsafe
	}
	for {
		s, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		current, ok := s.Pending[fence.ID]
		if !ok {
			prior, err := a.Backend.LoadState(ctx, "authorization.completed", fence.ID)
			if err != nil {
				return err
			}
			var completed Fence
			if json.Unmarshal(prior.Data, &completed) == nil && completed == fence {
				return nil
			}
			return ErrUnsafe
		}
		if current != fence {
			return inbox.ErrFenced
		}
		if len(s.Active) != 0 {
			return ErrUnsafe
		}
		delete(s.Pending, fence.ID)
		delete(s.Sources, fence.ID)
		if s.Epoch == ^uint64(0) {
			return ErrUnsafe
		}
		s.Epoch++
		raw, err := json.Marshal(fence)
		if err != nil {
			return fmt.Errorf("encoding completed fence: %w", err)
		}
		changes := append([]inbox.Change{}, evidence...)
		changes = append(changes, inbox.Change{Namespace: "authorization.completed", Key: fence.ID, Data: raw})
		err = a.saveAdmitted(ctx, version, s, changes, ownership)
		if errors.Is(err, inbox.ErrConflict) {
			for _, proof := range evidence {
				current, readErr := a.Backend.LoadState(ctx, proof.Namespace, proof.Key)
				if readErr != nil {
					return readErr
				}
				if current.Version != proof.Expected {
					return fmt.Errorf("security completion evidence changed: %w", err)
				}
			}
			continue
		}
		return err
	}
}

// NewID creates an operation identity that callers retain across uncertain retries.
func NewID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("creating security operation identity: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

// Observe cancels a subscription on any security epoch change or lost trust.
// The returned stop function cancels and joins the owned subscription goroutine.
func (a Authority) Observe(ctx context.Context, stamp Stamp) (context.Context, func()) {
	watching, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.Wait(watching, stamp)
		cancel(ErrUnsafe)
	}()
	return watching, func() { cancel(context.Canceled); <-done }
}

// DeletionStamp permits deletion outcome metadata under pending deletion fences.
// It grants no content access and refuses every other unresolved security transition.
func (a Authority) DeletionStamp(ctx context.Context) (Stamp, error) {
	s, _, err := a.load(ctx)
	if err != nil {
		return Stamp{}, err
	}
	for _, f := range s.Pending {
		if f.Kind != Deletion {
			return Stamp{}, ErrUnsafe
		}
	}
	return s.Stamp, nil
}

// PublishDeletionResult reserves delivery of an authorized deletion outcome only.
// It never permits a content response or a watch notification under a pending fence.
func (a Authority) PublishDeletionResult(ctx context.Context, stamp Stamp) (*Permit, error) {
	return a.reserve(ctx, stamp, false, nil, "", true)
}
