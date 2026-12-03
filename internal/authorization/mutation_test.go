package authorization_test

import (
	"context"
	"errors"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestMutationUnderRequiresExactPendingFence(t *testing.T) {
	for _, name := range []string{"changed scope", "changed epoch", "retired fence"} {
		t.Run(name, func(t *testing.T) {
			_, authority := open(t)
			fence, err := authority.Begin(t.Context(), "acl", "source/container", authorization.Resync)
			if err != nil {
				t.Fatal(err)
			}
			switch name {
			case "changed scope":
				fence.Scope = "another/container"
			case "changed epoch":
				fence.Epoch++
			case "retired fence":
				if err := authority.Complete(t.Context(), fence, []inbox.Change{{Namespace: "verified", Key: "acl", Data: []byte("reconciled")}}); err != nil {
					t.Fatal(err)
				}
			}
			permit, err := authority.MutateUnder(t.Context(), fence)
			if !errors.Is(err, authorization.ErrUnsafe) {
				if permit != nil {
					_ = permit.Release(t.Context())
				}
				t.Fatalf("mutation with superseded obligation = %v", err)
			}
		})
	}
}

func TestCompletedAcceptanceCannotBypassSecurityFence(t *testing.T) {
	for _, kind := range []authorization.Kind{authorization.Deletion, authorization.Policy} {
		t.Run(string(kind), func(t *testing.T) {
			_, authority := open(t)
			env := ingress.Envelope{Kind: "ingest.event", Source: "source", Caller: "source-client", Identity: "original", Payload: []byte(`{"kind":"issue"}`)}
			accept := func(context.Context) (inbox.Receipt, error) { return inbox.Receipt{ID: "accepted", Sequence: 1}, nil }
			if _, err := authority.AdmissionGuard(t.Context(), env, accept); err != nil {
				t.Fatal(err)
			}
			pending, err := authority.Pending(t.Context())
			if err != nil || len(pending) != 1 {
				t.Fatalf("acceptance fence = %+v, %v", pending, err)
			}
			if err := authority.Complete(t.Context(), pending[0], []inbox.Change{{Namespace: "verified", Key: "receipt", Data: []byte("reconciled")}}); err != nil {
				t.Fatal(err)
			}
			if _, err := authority.Begin(t.Context(), "erase", "*", kind); err != nil {
				t.Fatal(err)
			}
			called := false
			_, err = authority.AdmissionGuard(t.Context(), env, func(ctx context.Context) (inbox.Receipt, error) {
				called = true
				return accept(ctx)
			})
			if !errors.Is(err, authorization.ErrUnsafe) || called {
				t.Fatalf("repeated acceptance crossed pending %s: callback=%v, err=%v", kind, called, err)
			}
		})
	}
}

func TestAdmittedSourceAcceptanceKeepsDeletionObligationDistinct(t *testing.T) {
	for _, stage := range []control.Stage{control.Ingest, control.Sources} {
		t.Run(string(stage), func(t *testing.T) {
			backend, authority := open(t)
			fence, err := authority.Begin(t.Context(), "deletion", "source", authorization.Deletion)
			if err != nil {
				t.Fatal(err)
			}
			adapter := ingress.Adapter{Backend: backend, Source: "source", Kind: ingress.EventKind, Validate: func(string, []byte) error { return nil }, Guard: authority.AdmissionGuard}
			accept := func(ctx context.Context) error {
				_, err := adapter.Accept(ctx, "sender", "revision", []byte(`{"kind":"issue"}`))
				return err
			}
			receipt, err := adapter.Accept(t.Context(), "sender", "arrival", []byte(`{"kind":"issue"}`))
			if err != nil {
				t.Fatalf("unadmitted acceptance during deletion = %v", err)
			}
			arrived, err := adapter.Lookup(t.Context(), "sender", receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := authority.ReplayGuard(t.Context(), arrived, func(context.Context) error {
				t.Error("unadmitted replay crossed the pending deletion")
				return nil
			}); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("unadmitted replay during deletion = %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			finished := make(chan error, 1)
			result := make(chan error, 1)
			go func() {
				finished <- control.RunParticipant(ctx, backend, "source", []control.Stage{stage}, func(admitted context.Context, _ control.Assignment) (control.StageResult, error) {
					err := accept(admitted)
					select {
					case result <- err:
					default:
					}
					return control.StageResult{Complete: err == nil}, err
				})
			}()
			defer func() {
				cancel()
				if err := <-finished; err != nil {
					t.Error(err)
				}
			}()
			stop := controltest.Start(t, backend, controltest.Participant{Name: "source", Stage: stage})
			defer stop()
			select {
			case err := <-result:
				if err != nil {
					t.Fatalf("admitted source acceptance = %v", err)
				}
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
			if _, err := authority.DeletionReceipt(t.Context(), fence); !errors.Is(err, inbox.ErrNotFound) {
				t.Fatalf("source acceptance bound the deletion to its receipt: %v", err)
			}
			if _, err := authority.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("admitted acceptance retired deletion = %v", err)
			}
		})
	}
}
