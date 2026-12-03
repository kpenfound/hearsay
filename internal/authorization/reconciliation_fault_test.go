package authorization_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

type afterSecurityWrite struct {
	inbox.Backend
	matches func(inbox.Batch) bool
	lose    bool
}

func (b *afterSecurityWrite) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	if b.lose && b.matches(batch) {
		b.lose = false
		result, err := b.Backend.Accept(ctx, batch)
		if err != nil {
			return result, err
		}
		return inbox.BatchResult{}, inbox.ErrStorage
	}
	return b.Backend.Accept(ctx, batch)
}

func TestLostSourceAndBoundaryResponsesRetainDenial(t *testing.T) {
	for _, name := range []string{"source completion", "boundary capture"} {
		t.Run(name, func(t *testing.T) {
			store, a := open(t)
			receipt := acceptSource(t, a, "private", inbox.Pending)
			if err := store.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored"}}); err != nil {
				t.Fatal(err)
			}
			fences, err := a.Pending(t.Context())
			if err != nil || len(fences) != 1 {
				t.Fatalf("pending source = %+v, %v", fences, err)
			}
			if name == "boundary capture" {
				if err := a.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			matchNamespace := "authorization"
			if name == "boundary capture" {
				matchNamespace = "authorization.boundaries"
			}
			fault := &afterSecurityWrite{Backend: store, lose: true, matches: func(batch inbox.Batch) bool {
				for _, change := range batch.Changes {
					if change.Namespace == matchNamespace && !change.CheckOnly {
						return true
					}
				}
				return false
			}}
			_, a = private(t, fault)
			attempt := func() error {
				if name == "source completion" {
					return a.Reconcile(t.Context())
				}
				_, err := a.CaptureSources(t.Context(), "lost-response", fences)
				return err
			}
			if err := attempt(); !errors.Is(err, inbox.ErrStorage) {
				t.Fatalf("lost private response = %v, want storage refusal", err)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("uncertain source response established serving trust: %v", err)
			}
			if err := attempt(); err != nil {
				t.Fatalf("idempotent private recovery = %v", err)
			}
			completed, err := a.SourceCompletions(t.Context())
			if err != nil || len(completed) != 1 || completed[0].Receipt != receipt {
				t.Fatalf("recovered source completion = %+v, %v", completed, err)
			}
			first, err := a.CaptureSources(t.Context(), "lost-response", fences)
			if err != nil {
				t.Fatal(err)
			}
			second, err := a.CaptureSources(t.Context(), "lost-response", fences)
			if err != nil || !reflect.DeepEqual(first, second) {
				t.Fatalf("captured retry = %+v, %v; want %+v", second, err, first)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("successful source recovery retired a serving fence: %v", err)
			}
		})
	}
}

type beforeSecurityWrite struct {
	inbox.Backend
	before func(context.Context)
}

func (b *beforeSecurityWrite) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	if b.before != nil {
		for _, change := range batch.Changes {
			if change.Namespace == "authorization" && !change.CheckOnly {
				before := b.before
				b.before = nil
				before(ctx)
				break
			}
		}
	}
	return b.Backend.Accept(ctx, batch)
}

func TestResyncCompletionRacingNewObligationStaysFenced(t *testing.T) {
	for _, name := range []string{"new request before settlement", "new request during settlement"} {
		t.Run(name, func(t *testing.T) {
			backend, a := open(t)
			store := connector.LocalResyncs{Backend: backend}
			request := func(ctx context.Context) error {
				return a.ResyncAdmission(ctx, "source", "private", func(ctx context.Context) error {
					return store.Owe(ctx, "source", "private")
				})
			}
			if err := request(t.Context()); err != nil {
				t.Fatal(err)
			}
			all, err := store.Resyncs(t.Context(), "source")
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := store.Finish(t.Context(), "source", all[0]); err != nil || !ok {
				t.Fatalf("source walk = %v, %v", ok, err)
			}
			all, err = store.Resyncs(t.Context(), "source")
			if err != nil {
				t.Fatal(err)
			}
			settled := all[0]
			complete := a
			if name == "new request before settlement" {
				if err := request(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				complete.Backend = &beforeSecurityWrite{Backend: backend, before: func(ctx context.Context) {
					if err := request(ctx); err != nil {
						t.Fatal(err)
					}
				}}
			}
			if err := complete.CompleteResync(t.Context(), "source", settled); err == nil {
				t.Fatal("stale resync established source completion")
			}
			proven, err := a.SourceCompletions(t.Context())
			if err != nil || len(proven) != 0 {
				t.Fatalf("stale walk became derived reconciliation input: %+v, %v", proven, err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 2 {
				t.Fatalf("racing request lost security fences: %+v, %v", pending, err)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("stale settlement authorized content: %v", err)
			}
		})
	}
}
