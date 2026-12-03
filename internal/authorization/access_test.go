package authorization_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func public() connector.ACL { return connector.ACL{{Kind: connector.ACLPublic}} }

func only(who string) connector.ACL {
	return connector.ACL{{Kind: connector.ACLIdentity, Source: "source", NativeID: who}}
}

func at(container, artifact string) connector.AccessRef {
	return connector.AccessRef{Source: "source", Container: container, Artifact: artifact}
}

func held(container, artifact string, acl connector.ACL) authorization.AccessHeld {
	return authorization.AccessHeld{AccessRef: at(container, artifact), ACL: acl, Count: 2}
}

type claimed struct {
	Claims []connector.AccessClaim
	None   bool
}

func claims(env ingress.Envelope) (string, []connector.AccessClaim, bool) {
	var c claimed
	if json.Unmarshal(env.Payload, &c) != nil || c.None {
		return "", nil, false
	}
	return "domain", c.Claims, len(c.Claims) != 0
}

func claimEnvelope(identity string, c claimed) ingress.Envelope {
	raw, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return ingress.Envelope{Kind: "ingest.tracker", Source: "source", Caller: "sender", Identity: identity, Payload: raw}
}

func offer(ctx context.Context, a authorization.Authority, env ingress.Envelope) (inbox.Receipt, error) {
	return a.AdmissionGuard(ctx, env, func(ctx context.Context) (inbox.Receipt, error) { return offerAppend(ctx, a, env) })
}

func offerAppend(ctx context.Context, a authorization.Authority, env ingress.Envelope) (inbox.Receipt, error) {
	raw, err := json.Marshal(env)
	if err != nil {
		return inbox.Receipt{}, err
	}
	return ingress.Append(ctx, a.Backend, inbox.AppendRequest{Kind: env.Kind, Identity: env.Identity, Owner: ingress.Owner(env.Source, env.Caller), Payload: raw})
}

func establish(t *testing.T, a authorization.Authority, domain connector.AccessDomain, inventory authorization.AccessInventory) {
	t.Helper()
	domain.Name, domain.Sources = "domain", []string{"source"}
	read := func(context.Context, connector.AccessDomain) (authorization.AccessInventory, error) {
		return inventory, nil
	}
	if err := a.EstablishAccess(t.Context(), []connector.AccessDomain{domain}, claims, read, nil, 0); err != nil {
		t.Fatal(err)
	}
}

func claim(ref connector.AccessRef, acl connector.ACL) connector.AccessClaim {
	return connector.AccessClaim{AccessRef: ref, ACL: acl}
}

func inherits(ref, from connector.AccessRef) connector.AccessClaim {
	return connector.AccessClaim{AccessRef: ref, Inherits: &from}
}

var (
	placedDomain = connector.AccessDomain{Placed: true}
	uniform      = authorization.AccessInventory{Complete: true, Lists: []authorization.AccessHeld{held("ENG", "", public()), held("SEC", "", only("sec"))}}
	mixed        = authorization.AccessInventory{Complete: true,
		Lists:     []authorization.AccessHeld{held("ENG", "", public()), held("ENG", "", only("ann"))},
		Artifacts: []authorization.AccessHeld{held("ENG", "1", public()), held("ENG", "2", only("ann"))}}
	sessions = authorization.AccessInventory{Complete: true,
		Lists:     []authorization.AccessHeld{held("kern", "", only("kyle")), held("scout", "", only("ann"))},
		Artifacts: []authorization.AccessHeld{held("kern", "s1", only("kyle")), held("scout", "s2", only("ann"))}}
)

func TestAcceptanceFencesOnlyAccessThatMayChange(t *testing.T) {
	for _, tc := range []struct {
		name      string
		domain    connector.AccessDomain
		inventory authorization.AccessInventory
		offered   []claimed
		available bool
	}{
		{"new artifact of a uniform container", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "9"), public())}}}, true},
		{"the container's list in another order and label", placedDomain,
			authorization.AccessInventory{Complete: true, Lists: []authorization.AccessHeld{held("ENG", "", append(only("a"), only("b")...))}},
			[]claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "9"), connector.ACL{{Kind: connector.ACLIdentity, Source: "source", NativeID: "b", Label: "B"}, {Kind: connector.ACLIdentity, Source: "source", NativeID: "a"}})}}}, true},
		{"several artifacts at once", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "9"), public()), claim(at("SEC", "4"), only("sec"))}}}, true},
		{"first artifacts of an empty container", placedDomain, uniform, []claimed{
			{Claims: []connector.AccessClaim{claim(at("NEW", "1"), only("ann"))}}, {Claims: []connector.AccessClaim{claim(at("NEW", "2"), only("ann"))}}}, true},
		{"a second list in a container that was empty", placedDomain, uniform, []claimed{
			{Claims: []connector.AccessClaim{claim(at("NEW", "1"), only("ann"))}}, {Claims: []connector.AccessClaim{claim(at("NEW", "2"), only("kyle"))}}}, false},
		{"narrowed artifact", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "1"), only("ann"))}}}, false},
		{"widened artifact", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{claim(at("SEC", "1"), public())}}}, false},
		{"one of several artifacts narrowed", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "9"), public()), claim(at("ENG", "1"), only("ann"))}}}, false},
		{"known artifact of a mixed container", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "2"), only("ann"))}}}, true},
		{"new artifact under a list the mixed container holds", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "3"), only("ann"))}}}, true},
		{"artifact moved between the mixed container's lists", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "1"), only("ann"))}}}, false},
		{"accepted artifact moved before its replay", placedDomain, mixed, []claimed{
			{Claims: []connector.AccessClaim{claim(at("ENG", "3"), public())}}, {Claims: []connector.AccessClaim{claim(at("ENG", "3"), only("ann"))}}}, false},
		{"list the container does not hold", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "3"), only("kyle"))}}}, false},
		{"mixed container too large to track", placedDomain,
			authorization.AccessInventory{Lists: mixed.Lists}, []claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "3"), public())}}}, false},
		{"child of a held artifact", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{inherits(at("ENG", "2:c"), at("ENG", "2"))}}}, true},
		{"child of an accepted artifact", placedDomain, mixed, []claimed{
			{Claims: []connector.AccessClaim{claim(at("ENG", "3"), only("ann"))}}, {Claims: []connector.AccessClaim{inherits(at("ENG", "3:c"), at("ENG", "3"))}}}, true},
		{"child moved to another parent's list", placedDomain, mixed, []claimed{
			{Claims: []connector.AccessClaim{inherits(at("ENG", "c"), at("ENG", "1"))}}, {Claims: []connector.AccessClaim{inherits(at("ENG", "c"), at("ENG", "2"))}}}, false},
		{"child of an unknown artifact", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{inherits(at("ENG", "7:c"), at("ENG", "7"))}}}, false},
		{"child in a container with nothing held", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{inherits(at("NEW", "c"), at("NEW", "p"))}}}, false},
		{"propagated list everything already has", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{{AccessRef: at("SEC", "SEC"), ACL: only("sec"), Propagates: true}}}}, true},
		{"propagated list over a child with another", placedDomain, mixed, []claimed{{Claims: []connector.AccessClaim{{AccessRef: at("ENG", "1"), ACL: public(), Propagates: true}}}}, false},
		{"event of a held session", connector.AccessDomain{}, sessions, []claimed{{Claims: []connector.AccessClaim{claim(at("kern", "s1"), only("kyle"))}}}, true},
		{"new session", connector.AccessDomain{}, sessions, []claimed{{Claims: []connector.AccessClaim{claim(at("kern", "s3"), only("kyle"))}}}, true},
		{"another agent's session id", connector.AccessDomain{}, sessions, []claimed{{Claims: []connector.AccessClaim{claim(at("scout", "s1"), only("ann"))}}}, false},
		{"a session id another agent just started", connector.AccessDomain{}, sessions, []claimed{
			{Claims: []connector.AccessClaim{claim(at("kern", "s3"), only("kyle"))}}, {Claims: []connector.AccessClaim{claim(at("scout", "s3"), only("ann"))}}}, false},
		{"a session for someone the agent has none for", connector.AccessDomain{}, sessions, []claimed{{Claims: []connector.AccessClaim{claim(at("kern", "s3"), only("ann"))}}}, false},
		{"container whose last proven holder was changed", placedDomain, authorization.AccessInventory{Complete: true, Lists: []authorization.AccessHeld{{AccessRef: at("ENG", ""), ACL: public(), Count: 1}}},
			[]claimed{{Claims: []connector.AccessClaim{claim(at("ENG", "1"), only("ann"))}}}, false},
		{"too many sessions under several lists", connector.AccessDomain{}, authorization.AccessInventory{Lists: sessions.Lists}, []claimed{{Claims: []connector.AccessClaim{claim(at("kern", "s3"), only("kyle"))}}}, false},
		{"too many artifacts under one list", connector.AccessDomain{}, authorization.AccessInventory{Lists: []authorization.AccessHeld{held("room", "", public())}},
			[]claimed{{Claims: []connector.AccessClaim{claim(at("room", "m"), public())}}}, true},
		{"request without a claim", placedDomain, uniform, []claimed{{None: true}}, false},
		{"claim without access", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{{AccessRef: at("ENG", "9")}}}}, false},
		{"claim about a source outside the domain", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{claim(connector.AccessRef{Source: "other", Container: "ENG", Artifact: "9"}, public())}}}, false},
		{"unmodelled extra claim", placedDomain, uniform, []claimed{{Claims: []connector.AccessClaim{{AccessRef: at("ENG", "9"), ACL: public(), Inherits: &connector.AccessRef{Source: "source", Container: "ENG", Artifact: "1"}}}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, owner := open(t)
			establish(t, owner, tc.domain, tc.inventory)
			_, a := private(t, store)
			a.Claims = claims
			stamp, err := a.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for i, c := range tc.offered {
				if _, err := owner.Snapshot(t.Context()); err != nil {
					t.Fatalf("offer %d was already refused: %v", i, err)
				}
				if _, err := offer(t.Context(), a, claimEnvelope(fmt.Sprint(i), c)); err != nil {
					t.Fatal(err)
				}
			}
			after, err := owner.Snapshot(t.Context())
			if tc.available {
				if err != nil || after != stamp {
					t.Fatalf("serving after unchanged access = %+v, %v; want %+v", after, err, stamp)
				}
				return
			}
			if !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("serving survived access that may change: %+v, %v", after, err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 1 || pending[0].Kind != authorization.Ingestion {
				t.Fatalf("fences = %+v, %v", pending, err)
			}
		})
	}
}

func routine(identity string) ingress.Envelope {
	return claimEnvelope(identity, claimed{Claims: []connector.AccessClaim{claim(at("ENG", identity), public())}})
}

func narrow(identity, artifact string) ingress.Envelope {
	return claimEnvelope(identity, claimed{Claims: []connector.AccessClaim{claim(at("ENG", artifact), only("ann"))}})
}

func replayAll(t *testing.T, a authorization.Authority) {
	t.Helper()
	stats, err := a.Backend.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	replayThrough(t, a, stats.Sequence)
}

func replayThrough(t *testing.T, a authorization.Authority, sequence uint64) {
	t.Helper()
	records, err := a.Backend.PendingThrough(t.Context(), sequence, 0, 128)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		replayRecord(t, a, record)
	}
}

func replayRecord(t *testing.T, a authorization.Authority, record inbox.Record) {
	t.Helper()
	if err := a.ReplayGuard(t.Context(), record, func(ctx context.Context) error {
		return a.Backend.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: record.Receipt.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored"}})
	}); err != nil {
		t.Fatal(err)
	}
}

func retireSettled(t *testing.T, a authorization.Authority) int {
	t.Helper()
	settled, err := a.SourceCompletions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range settled {
		if err := a.Complete(t.Context(), s.Fence, []inbox.Change{{Namespace: "verified", Key: s.Fence.ID, Data: []byte("reconciled")}}); err != nil {
			t.Fatal(err)
		}
	}
	return len(settled)
}

// TestRoutineWorkStaysProvenAroundAnAccessChange keeps the routine events that
// arrive beside a change from refusing reads once the change itself is verified.
func TestRoutineWorkStaysProvenAroundAnAccessChange(t *testing.T) {
	for _, tc := range []struct {
		name      string
		domain    connector.AccessDomain
		inventory authorization.AccessInventory
		change    connector.AccessClaim
		routine   connector.AccessClaim
		sticky    connector.AccessClaim
	}{
		{"uniform container", placedDomain, uniform, claim(at("ENG", "1"), only("ann")), claim(at("ENG", "2"), public()), claim(at("ENG", "1"), public())},
		{"mixed container", placedDomain, mixed, claim(at("ENG", "1"), only("ann")), claim(at("ENG", "2"), only("ann")), claim(at("ENG", "1"), only("ann"))},
		{"child of the changed artifact", placedDomain, uniform, claim(at("ENG", "1"), only("ann")), inherits(at("ENG", "2:c"), at("ENG", "2")), inherits(at("ENG", "1:c"), at("ENG", "1"))},
		{"child of the changed artifact in a mixed container", placedDomain, mixed, claim(at("ENG", "1"), only("ann")), inherits(at("ENG", "2:c"), at("ENG", "2")), inherits(at("ENG", "1:c"), at("ENG", "1"))},
		{"unplaced artifacts", connector.AccessDomain{}, sessions, claim(at("scout", "s1"), only("ann")), claim(at("kern", "s9"), only("kyle")), claim(at("kern", "s1"), only("kyle"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, a := open(t)
			a.Claims = claims
			establish(t, a, tc.domain, tc.inventory)
			send := func(identity string, c connector.AccessClaim) {
				t.Helper()
				if _, err := offer(t.Context(), a, claimEnvelope(identity, claimed{Claims: []connector.AccessClaim{c}})); err != nil {
					t.Fatal(err)
				}
			}
			send("change", tc.change)
			change, err := a.Backend.Stats(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			send("routine", tc.routine)
			if pending, err := a.Pending(t.Context()); err != nil || len(pending) != 1 {
				t.Fatalf("fences = %+v, %v; want the change alone", pending, err)
			}
			replayThrough(t, a, change.Sequence)
			if n := retireSettled(t, a); n != 1 {
				t.Fatalf("settled %d fences, want the change", n)
			}
			if _, err := a.Snapshot(t.Context()); err != nil {
				t.Fatalf("routine work accepted beside a verified change refuses reads: %v", err)
			}
			send("changed artifact", tc.sticky)
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("a changed artifact's next event passed as routine: %v", err)
			}
		})
	}
}

func TestProvenAccessEndsWithAnySecurityChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, a authorization.Authority) authorization.Fence
		proven bool
	}{
		{"source deletion", func(t *testing.T, a authorization.Authority) authorization.Fence {
			return begin(t, a, "source", authorization.Deletion)
		}, false},
		{"operator deletion", func(t *testing.T, a authorization.Authority) authorization.Fence {
			return begin(t, a, "*", authorization.Deletion)
		}, false},
		{"container re-sync", func(t *testing.T, a authorization.Authority) authorization.Fence {
			return begin(t, a, "source/ENG", authorization.Resync)
		}, false},
		{"policy change", func(t *testing.T, a authorization.Authority) authorization.Fence {
			return begin(t, a, "*", authorization.Policy)
		}, false},
		{"another source's re-sync", func(t *testing.T, a authorization.Authority) authorization.Fence {
			return begin(t, a, "other/ENG", authorization.Resync)
		}, true},
		{"derived processing", func(t *testing.T, a authorization.Authority) authorization.Fence {
			return begin(t, a, "distiller", authorization.Processing)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, a := open(t)
			a.Claims = claims
			establish(t, a, placedDomain, uniform)
			fence := tc.change(t, a)
			if err := a.Complete(t.Context(), fence, []inbox.Change{{Namespace: "verified", Key: fence.ID, Data: []byte("done")}}); err != nil {
				t.Fatal(err)
			}
			if _, err := offer(t.Context(), a, routine("after")); err != nil {
				t.Fatal(err)
			}
			_, err := a.Snapshot(t.Context())
			if tc.proven != (err == nil) || (err != nil && !errors.Is(err, authorization.ErrUnsafe)) {
				t.Fatalf("serving after the change = %v, want proven %t", err, tc.proven)
			}
		})
	}
}

func begin(t *testing.T, a authorization.Authority, scope string, kind authorization.Kind) authorization.Fence {
	t.Helper()
	f, err := a.Begin(t.Context(), "change", scope, kind)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// TestRefusedAcceptanceOwesNothing refuses a changing event while a policy change is
// pending, without a fence that only its sender's retry could settle.
func TestRefusedAcceptanceOwesNothing(t *testing.T) {
	for _, kind := range []authorization.Kind{authorization.Policy} {
		for _, proven := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s proven %t", kind, proven), func(t *testing.T) {
				_, a := open(t)
				a.Claims = claims
				if proven {
					establish(t, a, placedDomain, uniform)
				}
				exclusion := begin(t, a, "other", kind)
				if _, err := offer(t.Context(), a, narrow("change", "1")); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("acceptance crossed a pending %s: %v", kind, err)
				}
				if pending, err := a.Pending(t.Context()); err != nil || len(pending) != 1 || pending[0] != exclusion {
					t.Fatalf("fences after the refusal = %+v, %v", pending, err)
				}
				if err := a.Complete(t.Context(), exclusion, []inbox.Change{{Namespace: "verified", Key: exclusion.ID, Data: []byte("done")}}); err != nil {
					t.Fatal(err)
				}
				if _, err := a.Snapshot(t.Context()); err != nil {
					t.Fatalf("a refused event refuses reads: %v", err)
				}
				if _, err := offer(t.Context(), a, narrow("change", "1")); err != nil {
					t.Fatal(err)
				}
				if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("the accepted change did not fence: %v", err)
				}
			})
		}
	}
}

// TestChangingAcceptanceDelaysDeletionThroughItsAppend holds a deletion's effect until
// an event accepted before it has returned.
func TestChangingAcceptanceDelaysDeletionThroughItsAppend(t *testing.T) {
	_, a := open(t)
	inside, finish := make(chan struct{}), make(chan struct{})
	accepted := make(chan error, 1)
	go func() {
		_, err := a.AdmissionGuard(t.Context(), narrow("open", "1"), func(context.Context) (inbox.Receipt, error) {
			close(inside)
			<-finish
			return inbox.Receipt{ID: "open", Sequence: 1}, nil
		})
		accepted <- err
	}()
	<-inside
	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := a.Begin(short, "change", "*", authorization.Deletion); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the deletion took effect during an acceptance: %v", err)
	}
	close(finish)
	if err := <-accepted; err != nil {
		t.Fatal(err)
	}
	begin(t, a, "*", authorization.Deletion)
}

// TestRoutineAcceptanceDelaysDeletionAndPolicy holds either change's effect until an
// acceptance without a fence of its own has returned. A pending policy change refuses
// later ones; a pending deletion admits them to local storage only.
func TestRoutineAcceptanceDelaysDeletionAndPolicy(t *testing.T) {
	for _, kind := range []authorization.Kind{authorization.Deletion, authorization.Policy} {
		for _, when := range []string{"before acceptance", "during acceptance"} {
			t.Run(string(kind)+" "+when, func(t *testing.T) {
				_, a := open(t)
				a.Claims = claims
				establish(t, a, placedDomain, uniform)
				if when == "before acceptance" {
					begin(t, a, "other", kind)
					_, err := offer(t.Context(), a, routine("late"))
					if kind == authorization.Policy && !errors.Is(err, authorization.ErrUnsafe) {
						t.Fatalf("acceptance crossed a pending %s: %v", kind, err)
					}
					if kind == authorization.Deletion && err != nil {
						t.Fatalf("local acceptance during a pending deletion = %v", err)
					}
					if pending, err := a.Pending(t.Context()); err != nil || len(pending) != 1 {
						t.Fatalf("fences = %+v, %v", pending, err)
					}
					return
				}
				inside, finish := make(chan struct{}), make(chan struct{})
				accepted := make(chan error, 1)
				go func() {
					_, err := a.AdmissionGuard(t.Context(), routine("open"), func(context.Context) (inbox.Receipt, error) {
						close(inside)
						<-finish
						return inbox.Receipt{ID: "open", Sequence: 1}, nil
					})
					accepted <- err
				}()
				<-inside
				changed := make(chan error, 1)
				go func() { _, err := a.Begin(t.Context(), "change", "*", kind); changed <- err }()
				for {
					if _, err := a.Snapshot(t.Context()); err != nil {
						break
					}
				}
				select {
				case err := <-changed:
					t.Fatalf("the %s took effect during an acceptance: %v", kind, err)
				default:
				}
				close(finish)
				if err := <-accepted; err != nil {
					t.Fatal(err)
				}
				if err := <-changed; err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestConcurrentNarrowingNeverPassesAsRoutine(t *testing.T) {
	for range 20 {
		store, owner := open(t)
		establish(t, owner, connector.AccessDomain{}, sessions)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, c := range []connector.AccessClaim{claim(at("kern", "race"), only("kyle")), claim(at("scout", "race"), only("ann"))} {
			_, a := private(t, store)
			a.Claims = claims
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if _, err := offer(t.Context(), a, claimEnvelope(c.Container, claimed{Claims: []connector.AccessClaim{c}})); err != nil {
					t.Error(err)
				}
			}()
		}
		close(start)
		wg.Wait()
		if _, err := owner.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
			t.Fatalf("two agents both took one session id without a fence: %v", err)
		}
	}
}

type revokingAccess struct {
	inbox.Backend
	once   sync.Once
	revoke func()
}

func (b *revokingAccess) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	for _, c := range batch.Changes {
		if c.Namespace == "authorization.access" && !c.CheckOnly {
			result, err := b.Backend.Accept(ctx, batch)
			b.once.Do(b.revoke)
			return result, err
		}
	}
	return b.Backend.Accept(ctx, batch)
}

func TestAccessChangedAfterItsProofFences(t *testing.T) {
	store, owner := open(t)
	establish(t, owner, connector.AccessDomain{}, sessions)
	var fence authorization.Fence
	backend := &revokingAccess{Backend: store, revoke: func() { fence = begin(t, owner, "source/kern", authorization.Resync) }}
	a := authorization.Authority{Backend: backend, Digest: "digest", Claims: claims}
	if _, err := offer(t.Context(), a, claimEnvelope("s3", claimed{Claims: []connector.AccessClaim{claim(at("kern", "s3"), only("kyle"))}})); err != nil {
		t.Fatal(err)
	}
	if err := owner.Complete(t.Context(), fence, []inbox.Change{{Namespace: "verified", Key: "resync", Data: []byte("done")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
		t.Fatalf("an acceptance relied on access proven before the change: %v", err)
	}
}

// TestRoutineAppendNeverLandsAfterAConcurrentChange lets an access change commit
// after a routine event was proven and before it is appended.
func TestRoutineAppendNeverLandsAfterAConcurrentChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, a authorization.Authority)
	}{
		{"the artifact's access", func(t *testing.T, a authorization.Authority) {
			if _, err := offer(t.Context(), a, narrow("change", "1")); err != nil {
				t.Error(err)
			}
		}},
		{"a re-sync", func(t *testing.T, a authorization.Authority) { begin(t, a, "source/ENG", authorization.Resync) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, owner := open(t)
			establish(t, owner, placedDomain, uniform)
			_, a := private(t, store)
			a.Claims = claims
			env := claimEnvelope("routine", claimed{Claims: []connector.AccessClaim{claim(at("ENG", "1"), public())}})
			raw, err := json.Marshal(env)
			if err != nil {
				t.Fatal(err)
			}
			var once sync.Once
			calls := 0
			receipt, err := a.AdmissionGuard(t.Context(), env, func(ctx context.Context) (inbox.Receipt, error) {
				once.Do(func() { tc.change(t, a) })
				calls++
				return ingress.Append(ctx, a.Backend, inbox.AppendRequest{Kind: env.Kind, Identity: env.Identity, Owner: ingress.Owner(env.Source, env.Caller), Payload: raw})
			})
			if err != nil || calls != 2 {
				t.Fatalf("acceptance = %+v after %d appends, %v", receipt, calls, err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 2 {
				t.Fatalf("fences = %+v, %v; want the change's and the event's own", pending, err)
			}
			if stats, err := store.Stats(t.Context()); err != nil || stats.Sequence != receipt.Sequence {
				t.Fatalf("the refused append was stored: %+v, %v", stats, err)
			}
		})
	}
}

// TestChangeReplayedAheadOfItsSequenceWaitsForEarlierRecords holds an admitted
// change, replayed at once, until the source's earlier routine record is replayed.
func TestChangeReplayedAheadOfItsSequenceWaitsForEarlierRecords(t *testing.T) {
	_, a := open(t)
	a.Claims = claims
	establish(t, a, placedDomain, uniform)
	if _, err := offer(t.Context(), a, claimEnvelope("earlier", claimed{Claims: []connector.AccessClaim{claim(at("ENG", "1"), public())}})); err != nil {
		t.Fatal(err)
	}
	receipt, err := offer(t.Context(), a, narrow("ahead", "1"))
	if err != nil {
		t.Fatal(err)
	}
	record, err := a.Backend.LookupReceipt(t.Context(), ingress.Owner("source", "sender"), receipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	replayRecord(t, a, record)
	fences, err := a.Pending(t.Context())
	if err != nil || len(fences) != 1 {
		t.Fatalf("fences = %+v, %v", fences, err)
	}
	if n := retireSettled(t, a); n != 0 {
		t.Fatalf("%d changes settled before an earlier record of their source", n)
	}
	if _, err := a.CaptureSources(t.Context(), "window", fences); !errors.Is(err, authorization.ErrUnsafe) {
		t.Fatalf("a change was captured before an earlier record of its source: %v", err)
	}
	replayAll(t, a)
	if n := retireSettled(t, a); n != 1 {
		t.Fatalf("settled %d changes, want 1", n)
	}
	if _, err := a.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestRebuiltAccessKeepsWorkAcceptedWhileItWasRead offers routine work under the
// earlier proof while a later window reads a new one.
func TestRebuiltAccessKeepsWorkAcceptedWhileItWasRead(t *testing.T) {
	_, a := open(t)
	a.Claims = claims
	establish(t, a, connector.AccessDomain{}, sessions)
	if _, err := offer(t.Context(), a, claimEnvelope("change", claimed{Claims: []connector.AccessClaim{claim(at("kern", "s2"), only("kyle"))}})); err != nil {
		t.Fatal(err)
	}
	replayAll(t, a)
	if n := retireSettled(t, a); n != 1 {
		t.Fatalf("settled %d fences", n)
	}
	domain := connector.AccessDomain{Name: "domain", Sources: []string{"source"}}
	read := func(context.Context, connector.AccessDomain) (authorization.AccessInventory, error) {
		_, err := offer(t.Context(), a, claimEnvelope("during", claimed{Claims: []connector.AccessClaim{claim(at("kern", "s3"), only("kyle"))}}))
		moved := sessions
		moved.Artifacts = []authorization.AccessHeld{held("kern", "s1", only("kyle")), held("kern", "s2", only("kyle"))}
		return moved, err
	}
	if err := a.EstablishAccess(t.Context(), []connector.AccessDomain{domain}, claims, read, nil, 0); err != nil {
		t.Fatal(err)
	}
	for i, c := range []connector.AccessClaim{claim(at("kern", "s2"), only("kyle")), claim(at("kern", "s3"), only("kyle"))} {
		if _, err := offer(t.Context(), a, claimEnvelope(fmt.Sprintf("after-%d", i), claimed{Claims: []connector.AccessClaim{c}})); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Snapshot(t.Context()); err != nil {
		t.Fatalf("rebuilt proof refuses routine work: %v", err)
	}
	if _, err := offer(t.Context(), a, claimEnvelope("taken", claimed{Claims: []connector.AccessClaim{claim(at("scout", "s3"), only("ann"))}})); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
		t.Fatalf("rebuilt proof forgot a session accepted while it was read: %v", err)
	}
}

func TestEstablishedAccessAccountsForAcceptedWork(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before func(t *testing.T, a authorization.Authority)
		proven bool
		fences int
	}{
		{"nothing accepted", func(*testing.T, authorization.Authority) {}, true, 0},
		{"routine work accepted", func(t *testing.T, a authorization.Authority) {
			if _, err := offer(t.Context(), a, routine("pending")); err != nil {
				t.Fatal(err)
			}
		}, true, 0},
		{"a burst of routine work accepted", func(t *testing.T, a authorization.Authority) {
			for n := range 70 {
				if _, err := offer(t.Context(), a, routine(fmt.Sprintf("pending-%d", n))); err != nil {
					t.Fatal(err)
				}
			}
		}, true, 0},
		{"narrowing accepted", func(t *testing.T, a authorization.Authority) {
			if _, err := offer(t.Context(), a, narrow("narrow", "1")); err != nil {
				t.Fatal(err)
			}
		}, true, 1},
		{"narrowing among routine work", func(t *testing.T, a authorization.Authority) {
			for _, env := range []ingress.Envelope{routine("1"), narrow("narrow", "1"), routine("2")} {
				if _, err := offer(t.Context(), a, env); err != nil {
					t.Fatal(err)
				}
			}
		}, true, 1},
		{"every holder of a list narrowed", func(t *testing.T, a authorization.Authority) {
			for _, artifact := range []string{"1", "2"} {
				if _, err := offer(t.Context(), a, narrow("narrow-"+artifact, artifact)); err != nil {
					t.Fatal(err)
				}
			}
		}, false, 0},
		{"unclaimed work accepted", func(t *testing.T, a authorization.Authority) {
			if _, err := offer(t.Context(), a, claimEnvelope("none", claimed{None: true})); err != nil {
				t.Fatal(err)
			}
		}, false, 0},
		{"acceptance interrupted", func(t *testing.T, a authorization.Authority) {
			if _, err := a.AdmissionGuard(t.Context(), routine("lost"), func(context.Context) (inbox.Receipt, error) {
				return inbox.Receipt{}, inbox.ErrStorage
			}); !errors.Is(err, inbox.ErrStorage) {
				t.Fatal(err)
			}
		}, false, 0},
		{"re-sync owed", func(t *testing.T, a authorization.Authority) { begin(t, a, "source/ENG", authorization.Resync) }, false, 0},
		{"deletion pending", func(t *testing.T, a authorization.Authority) { begin(t, a, "*", authorization.Deletion) }, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, a := open(t)
			a.Claims = claims
			tc.before(t, a)
			establish(t, a, placedDomain, uniform)
			proof, err := store.LoadState(t.Context(), "authorization", "authority")
			if err != nil {
				t.Fatal(err)
			}
			var state struct{ Access map[string]any }
			if err := json.Unmarshal(proof.Data, &state); err != nil || (len(state.Access) == 1) != tc.proven {
				t.Fatalf("proof = %+v, %v; want %t", state.Access, err, tc.proven)
			}
			if !tc.proven {
				return
			}
			if _, err := offer(t.Context(), a, routine("after")); err != nil {
				t.Fatal(err)
			}
			if pending, err := a.Pending(t.Context()); err != nil || len(pending) != tc.fences {
				t.Fatalf("fences = %+v, %v; want %d", pending, err, tc.fences)
			}
		})
	}
}

func TestAccessArrivingDuringItsProofIsAccountedFor(t *testing.T) {
	for _, tc := range []struct {
		name   string
		env    ingress.Envelope
		fences int
	}{
		{"routine", routine("arriving"), 0},
		{"narrowing", narrow("arriving", "1"), 1},
		{"unclaimed", claimEnvelope("arriving", claimed{None: true}), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, a := open(t)
			a.Claims = claims
			domain := connector.AccessDomain{Name: "domain", Placed: true, Sources: []string{"source"}}
			read := func(context.Context, connector.AccessDomain) (authorization.AccessInventory, error) {
				_, err := offer(t.Context(), a, tc.env)
				return uniform, err
			}
			if err := a.EstablishAccess(t.Context(), []connector.AccessDomain{domain}, claims, read, nil, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := offer(t.Context(), a, routine("after")); err != nil {
				t.Fatal(err)
			}
			if pending, err := a.Pending(t.Context()); err != nil || len(pending) != tc.fences {
				t.Fatalf("fences = %+v, %v; want %d", pending, err, tc.fences)
			}
		})
	}
}

func TestProvenAccessSurvivesOwnerRestart(t *testing.T) {
	dir := t.TempDir()
	a, stop := ownerProcess(t, dir)
	if err := a.Initialize(t.Context()); err != nil {
		t.Fatal(err)
	}
	establish(t, a, placedDomain, mixed)
	a.Claims = claims
	if _, err := offer(t.Context(), a, claimEnvelope("3", claimed{Claims: []connector.AccessClaim{claim(at("ENG", "3"), public())}})); err != nil {
		t.Fatal(err)
	}
	stop()
	a, stop = ownerProcess(t, dir)
	defer stop()
	a.Claims = claims
	if err := a.Initialize(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := offer(t.Context(), a, routine("4")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Snapshot(t.Context()); err != nil {
		t.Fatalf("restart lost proven access: %v", err)
	}
	if _, err := offer(t.Context(), a, claimEnvelope("narrow", claimed{Claims: []connector.AccessClaim{claim(at("ENG", "3"), only("ann"))}})); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
		t.Fatalf("restart forgot an accepted artifact's access: %v", err)
	}
}
