package authorization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/kpenfound/hearsay/internal/inbox"
)

func incarnation(backend inbox.Backend) string {
	if owner, ok := backend.(interface{ Incarnation() string }); ok {
		return owner.Incarnation()
	}
	return ""
}

// RecoverOwner retires reservations held inside an owner process that no longer
// exists. Exclusive storage proves that process ended: its local acceptances are
// either durable or absent and its transmissions are over, so those reservations
// exclude nothing. A replay may still have an authoritative commit in flight, so
// replays are retired only under barrier; a nil barrier retains them. Client-held
// reservations are never retired here, because an owner restart proves nothing
// about a client. Security fences are untouched.
func (a Authority) RecoverOwner(ctx context.Context, deployment string, barrier inbox.CommitBarrier) error {
	current := incarnation(a.Backend)
	if current == "" {
		return nil
	}
	dead := func(r reservation) bool { return r.Owner != "" && r.Owner != current }
	replay := func(r reservation) bool { return strings.HasPrefix(r.Operation, "replay:") }
	retire := func(selected func(reservation) bool) error {
		for {
			s, version, err := a.load(ctx)
			if err != nil {
				return err
			}
			found := false
			for id, r := range s.Active {
				if dead(r) && selected(r) {
					delete(s.Active, id)
					found = true
				}
			}
			if !found {
				return nil
			}
			err = a.save(ctx, version, s, nil)
			if errors.Is(err, inbox.ErrConflict) {
				continue
			}
			return err
		}
	}
	raw, err := a.Backend.LoadState(ctx, namespace, key)
	if err != nil {
		return fmt.Errorf("loading authorization: %w", err)
	}
	if raw.Version == 0 {
		return nil
	}
	if err := retire(func(r reservation) bool { return !replay(r) }); err != nil {
		return err
	}
	if barrier == nil {
		return nil
	}
	s, _, err := a.load(ctx)
	if err != nil {
		return err
	}
	for _, r := range s.Active {
		if dead(r) && replay(r) {
			return barrier(ctx, deployment, func() error { return retire(replay) })
		}
	}
	return nil
}

// Obligations counts durable exclusions without exposing scopes or identities.
type Obligations struct {
	Fences       map[Kind]int `json:"fences"`
	Reservations int          `json:"reservations"`
	// Proven counts the source domains whose routine acceptances need no fence.
	Proven int `json:"proven_domains"`
}

// ReadObligations reports pending security fences and held reservations from local
// state of any configuration digest. It grants nothing.
func ReadObligations(ctx context.Context, backend inbox.Backend) (Obligations, error) {
	out := Obligations{Fences: map[Kind]int{}}
	s, version, err := read(ctx, backend)
	if err != nil || version == 0 {
		return out, err
	}
	for _, f := range s.Pending {
		out.Fences[f.Kind]++
	}
	out.Reservations, out.Proven = len(s.Active), len(s.Access)
	return out, nil
}

// Transition is one offline move of retained authority to a configuration digest.
type Transition struct {
	From, To string
	// Sources are every configured source identity before and after the move.
	Sources []string
}

// Changes returns the conditional writes that establish fresh trust for To. It runs
// only under exclusive storage with every service stopped and is committed under the
// commit barrier, which together end every reservation. Pending fences and settled
// source work are retained. A bootstrap fence refuses all use until startup has
// re-fenced retained records and obligations, and one fence per source refuses
// serving until a processing window has verified that source's derived ACLs: the
// configuration itself is never reconciliation evidence.
func (t Transition) Changes(ctx context.Context, backend inbox.Backend) ([]inbox.Change, error) {
	s, version, err := read(ctx, backend)
	if err != nil || version == 0 {
		return nil, err
	}
	if s.Digest != t.From || t.To == "" || s.Epoch == ^uint64(0) {
		return nil, ErrUnsafe
	}
	trust, err := NewID()
	if err != nil {
		return nil, err
	}
	s.Epoch++
	s.Stamp = Stamp{TrustID: trust, Digest: t.To, Epoch: s.Epoch, RedactionEpoch: s.Epoch}
	s.Active = map[string]reservation{}
	s.Access = nil
	s.Pending["bootstrap"] = Fence{ID: "bootstrap", Scope: "*", Kind: Policy, Epoch: s.Epoch}
	if s.Sources == nil {
		s.Sources = map[string]SourceCompletion{}
	}
	for _, source := range t.Sources {
		sum := sha256.Sum256([]byte(source))
		f := Fence{ID: "reconfigure-" + trust + "-" + hex.EncodeToString(sum[:8]), Scope: source, Kind: Ingestion, Epoch: s.Epoch}
		s.Pending[f.ID] = f
		s.Sources[f.ID] = SourceCompletion{Fence: f}
	}
	data, err := json.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("encoding authorization transition: %w", err)
	}
	return []inbox.Change{{Namespace: namespace, Key: key, Expected: version, Data: data}}, nil
}

// RetainedScopes lists the scopes of unresolved source obligations, which a
// configuration that no longer hosts them could never settle.
func RetainedScopes(ctx context.Context, backend inbox.Backend) ([]string, error) {
	s, _, err := read(ctx, backend)
	if err != nil {
		return nil, err
	}
	var out []string
	for id, f := range s.Pending {
		_, settled := s.Sources[id]
		operator := f.Kind == Deletion && f.Scope == "*"
		if f.Kind == Processing || f.Kind == Policy || settled || operator {
			continue
		}
		out = append(out, f.Scope)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// RecoverResyncs completes resync admissions a crash interrupted before their
// obligation was recorded. Each owes a new walk first, so only a walk begun after
// recovery can settle the fence. Call it before any source starts.
func (a Authority) RecoverResyncs(ctx context.Context, owe func(ctx context.Context, source, container string) error) error {
	pending, err := a.Pending(ctx)
	if err != nil {
		return err
	}
	for _, f := range pending {
		source, container, scoped := strings.Cut(f.Scope, "/")
		if f.Kind != Resync || !scoped || !slices.Contains(a.SourceIDs, source) {
			continue
		}
		armed, err := a.Backend.LoadState(ctx, "authorization.resync", f.ID)
		if err != nil {
			return err
		}
		if armed.Version != 0 {
			continue
		}
		if err := owe(ctx, source, container); err != nil {
			return fmt.Errorf("owing interrupted resync: %w", err)
		}
		if err := a.arm(ctx, f); err != nil {
			return err
		}
	}
	return nil
}

func (a Authority) arm(ctx context.Context, f Fence) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return fmt.Errorf("encoding resync admission: %w", err)
	}
	_, err = a.Backend.Accept(ctx, inbox.Batch{Changes: []inbox.Change{{Namespace: "authorization.resync", Key: f.ID, Data: raw}}})
	return err
}
