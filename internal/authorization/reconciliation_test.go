package authorization_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func acceptSource(t *testing.T, a authorization.Authority, identity string, status inbox.Status) inbox.Receipt {
	t.Helper()
	env := ingress.Envelope{Kind: "ingest.event", Source: "source", Caller: "sender", Identity: identity, Payload: []byte(`{"kind":"issue"}`)}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := a.AdmissionGuard(t.Context(), env, func(ctx context.Context) (inbox.Receipt, error) {
		return a.Backend.Append(ctx, inbox.AppendRequest{Kind: env.Kind, Identity: identity, Owner: ingress.Owner(env.Source, env.Caller), Payload: raw})
	})
	if err != nil {
		t.Fatal(err)
	}
	if status != inbox.Pending {
		if err := a.Backend.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: status, Code: "settled"}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	return receipt
}

func settleResync(t *testing.T, a authorization.Authority) connector.Resync {
	t.Helper()
	store := connector.LocalResyncs{Backend: a.Backend}
	if err := a.ResyncAdmission(t.Context(), "source", "private", func(ctx context.Context) error {
		return store.Owe(ctx, "source", "private")
	}); err != nil {
		t.Fatal(err)
	}
	all, err := store.Resyncs(t.Context(), "source")
	if err != nil || len(all) != 1 {
		t.Fatalf("source obligations = %+v, %v", all, err)
	}
	if ok, err := store.Finish(t.Context(), "source", all[0]); err != nil || !ok {
		t.Fatalf("source settlement = %v, %v", ok, err)
	}
	all, err = store.Resyncs(t.Context(), "source")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CompleteResync(t.Context(), "source", all[0]); err != nil {
		t.Fatal(err)
	}
	return all[0]
}

func TestSourceCompletionRetainsDerivedServingFence(t *testing.T) {
	for _, name := range []string{"committed receipt", "terminal receipt", "settled resync"} {
		t.Run(name, func(t *testing.T) {
			store, owner := open(t)
			_, a := private(t, store)
			stamp, err := a.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			var receipt inbox.Receipt
			var resync connector.Resync
			if name == "settled resync" {
				resync = settleResync(t, a)
			} else {
				status := inbox.Committed
				if name == "terminal receipt" {
					status = inbox.Terminal
				}
				receipt = acceptSource(t, a, "private", status)
			}
			for range 2 {
				if err := a.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
				if name == "settled resync" {
					if err := a.CompleteResync(t.Context(), "source", resync); err != nil {
						t.Fatal(err)
					}
				}
			}
			pending, err := owner.Pending(t.Context())
			if err != nil || len(pending) != 1 {
				t.Fatalf("derived reconciliation obligations = %+v, %v", pending, err)
			}
			completed, err := a.SourceCompletions(t.Context())
			if err != nil || len(completed) != 1 || completed[0].Fence != pending[0] ||
				completed[0].Receipt != receipt || completed[0].Resync != resync {
				t.Fatalf("durable source completion = %+v, %v", completed, err)
			}
			boundary, err := a.CaptureSources(t.Context(), "window-security", pending)
			if err != nil || !reflect.DeepEqual(boundary.Sources, completed) {
				t.Fatalf("captured security boundary = %+v, %v", boundary, err)
			}
			if _, err := owner.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("source completion authorized derived fallback: %v", err)
			}
			if _, err := a.Publish(t.Context(), stamp); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("source completion authorized a stale response: %v", err)
			}
		})
	}
}

func TestSourceBoundaryRejectsUnprovenTokens(t *testing.T) {
	for _, name := range []string{"pending receipt", "deletion", "altered epoch", "altered scope", "duplicate token", "active mutation"} {
		t.Run(name, func(t *testing.T) {
			_, a := open(t)
			status := inbox.Committed
			if name == "pending receipt" {
				status = inbox.Pending
			}
			acceptSource(t, a, "private", status)
			fences, err := a.Pending(t.Context())
			if err != nil || len(fences) != 1 {
				t.Fatalf("source fence = %+v, %v", fences, err)
			}
			switch name {
			case "deletion":
				fence, err := a.Begin(t.Context(), "delete", "*", authorization.Deletion)
				if err != nil {
					t.Fatal(err)
				}
				fences = []authorization.Fence{fence}
			case "altered epoch":
				fences[0].Epoch++
			case "altered scope":
				fences[0].Scope = "another-container"
			case "duplicate token":
				fences = append(fences, fences[0])
			case "active mutation":
				permit, err := a.Mutate(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer permit.Release(t.Context())
			}
			if _, err := a.CaptureSources(t.Context(), "unsafe", fences); err == nil {
				t.Fatal("captured work without exact settled and quiescent source proof")
			}
		})
	}
}

func TestSourceBoundarySurvivesPrivateOwnerRestartAndLaterInvalidation(t *testing.T) {
	for _, name := range []string{"later receipt", "later resync"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			a, stop := ownerProcess(t, dir)
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			acceptSource(t, a, "captured", inbox.Committed)
			completed, err := a.SourceCompletions(t.Context())
			if err != nil || len(completed) != 1 {
				t.Fatalf("source completion = %+v, %v", completed, err)
			}
			fences := []authorization.Fence{completed[0].Fence}
			before, err := a.CaptureSources(t.Context(), "retained", fences)
			if err != nil {
				t.Fatal(err)
			}
			if name == "later receipt" {
				acceptSource(t, a, "later", inbox.Committed)
			} else {
				settleResync(t, a)
			}
			stop()
			a, stop = ownerProcess(t, dir)
			defer stop()
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			after, err := a.CaptureSources(t.Context(), "retained", fences)
			if err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("retried captured boundary changed: %+v, %v; want %+v", after, err, before)
			}
			completed, err = a.SourceCompletions(t.Context())
			if err != nil || len(completed) != 2 {
				t.Fatalf("restart lost source obligations: %+v, %v", completed, err)
			}
			changed := []authorization.Fence{completed[0].Fence, completed[1].Fence}
			if _, err := a.CaptureSources(t.Context(), "retained", changed); !errors.Is(err, inbox.ErrConflict) {
				t.Fatalf("later invalidation changed an immutable boundary: %v", err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 2 {
				t.Fatalf("later security obligations were retired: %+v, %v", pending, err)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("restart or capture established serving trust: %v", err)
			}
		})
	}
}
