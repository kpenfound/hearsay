package authorization_test

import (
	"errors"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func captureSettled(t *testing.T, a authorization.Authority, id string) authorization.SourceBoundary {
	t.Helper()
	settled, err := a.SourceCompletions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	tokens := make([]authorization.Fence, 0, len(settled))
	for _, source := range settled {
		tokens = append(tokens, source.Fence)
	}
	boundary, err := a.CaptureSources(t.Context(), id, tokens)
	if err != nil {
		t.Fatal(err)
	}
	return boundary
}

func TestSourceRetirementRequiresUnchangedVerifiedAuthority(t *testing.T) {
	for _, name := range []string{"verified", "new ingestion", "new resync", "deletion", "active mutation", "changed boundary", "ownership replaced"} {
		t.Run(name, func(t *testing.T) {
			store, _ := open(t)
			_, a := private(t, store)
			acceptSource(t, a, "first", inbox.Committed)
			acceptSource(t, a, "second", inbox.Committed)
			boundary := captureSettled(t, a, "window")
			guard, err := a.VerificationGuard(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			var ownership uint64
			switch name {
			case "new ingestion":
				acceptSource(t, a, "later", inbox.Committed)
			case "new resync":
				settleResync(t, a)
			case "deletion":
				if _, err := a.Begin(t.Context(), "delete", "*", authorization.Deletion); err != nil {
					t.Fatal(err)
				}
			case "active mutation":
				permit, err := a.Mutate(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer permit.Release(t.Context())
			case "ownership replaced":
				ownership, err = store.AcquireFence(t.Context(), "prior-owner")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := store.AcquireFence(t.Context(), "replacement-owner"); err != nil {
					t.Fatal(err)
				}
			case "changed boundary":
				boundary.Sources[0].Fence.Epoch++
			}
			proof := []inbox.Change{{Namespace: "verified-acls", Key: "window", CheckOnly: true}}
			err = a.CompleteSources(t.Context(), boundary, guard, proof, ownership)
			if name == "verified" {
				if err != nil {
					t.Fatal(err)
				}
				if _, err := a.Snapshot(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := a.CompleteSources(t.Context(), boundary, guard, proof, ownership); err != nil {
					t.Fatalf("repeated verified completion = %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("retired source fences using changed authority or proof")
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("unsafe retirement admitted serving: %v", err)
			}
		})
	}
}

func TestSourceRetirementRecoversPartialLostResponse(t *testing.T) {
	for _, name := range []string{"private response loss", "owner restart"} {
		t.Run(name, func(t *testing.T) {
			var a authorization.Authority
			var stop func()
			if name == "owner restart" {
				dir := t.TempDir()
				a, stop = ownerProcess(t, dir)
				if err := a.Initialize(t.Context()); err != nil {
					t.Fatal(err)
				}
				acceptSource(t, a, "first", inbox.Committed)
				captured := captureSettled(t, a, "window")
				stop()
				a, stop = ownerProcess(t, dir)
				defer stop()
				boundary, err := a.SourceBoundaryFor(t.Context(), "window")
				if err != nil || boundary.ID != captured.ID || boundary.Stamp != captured.Stamp {
					t.Fatalf("restart boundary = %+v, %v", boundary, err)
				}
			} else {
				store, owner := open(t)
				acceptSource(t, owner, "first", inbox.Committed)
				acceptSource(t, owner, "second", inbox.Committed)
				captureSettled(t, owner, "window")
				fault := &afterSecurityWrite{Backend: store, lose: true, matches: func(batch inbox.Batch) bool {
					for _, change := range batch.Changes {
						if change.Namespace == "authorization.completed" {
							return true
						}
					}
					return false
				}}
				_, a = private(t, fault)
			}
			boundary, err := a.SourceBoundaryFor(t.Context(), "window")
			if err != nil {
				t.Fatal(err)
			}
			guard, err := a.VerificationGuard(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "verified-acls", Key: "window", CheckOnly: true}}
			err = a.CompleteSources(t.Context(), boundary, guard, proof, 0)
			if name == "private response loss" {
				if !errors.Is(err, inbox.ErrStorage) {
					t.Fatalf("lost completion response = %v", err)
				}
				if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("partial retirement admitted serving: %v", err)
				}
				guard, err = a.VerificationGuard(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				err = a.CompleteSources(t.Context(), boundary, guard, proof, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Snapshot(t.Context()); err != nil {
				t.Fatalf("verified restart/retry failed to restore serving: %v", err)
			}
		})
	}
}
