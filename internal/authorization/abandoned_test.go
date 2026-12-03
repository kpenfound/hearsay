package authorization_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func removal(identity string) ingress.Envelope {
	return ingress.Envelope{Kind: "ingest.event", Source: "source", Caller: "sender", Identity: identity, Payload: []byte(`{"kind":"tombstone"}`)}
}

func said(identity string) ingress.Envelope {
	return ingress.Envelope{Kind: "ingest.conversation", Source: "chat", Caller: "kern", Identity: identity, Payload: []byte(`{"text":"hello"}`)}
}

func receiptOf(t *testing.T, a authorization.Authority, env ingress.Envelope, receipt inbox.Receipt) inbox.Record {
	t.Helper()
	record, err := a.Backend.LookupReceipt(t.Context(), ingress.Owner(env.Source, env.Caller), receipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// TestPendingDeletionAcceptsWithoutReplaying keeps every kind of arrival durable while a
// deletion excludes reads and replay.
func TestPendingDeletionAcceptsWithoutReplaying(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  ingress.Envelope
	}{
		{"conversation", said("later")}, {"routine event", routine("later")}, {"access change", narrow("later", "1")},
		{"unclaimed event", claimEnvelope("later", claimed{None: true})}, {"second removal", removal("later")},
	} {
		for _, scope := range []string{"source", "other", "*"} {
			t.Run(tc.name+" under "+scope, func(t *testing.T) {
				dir := t.TempDir()
				store, err := inbox.Open(t.Context(), options(dir))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = store.Close() }()
				owner := authorization.Authority{Backend: store, Digest: "digest"}
				if err := owner.Initialize(t.Context()); err != nil {
					t.Fatal(err)
				}
				establish(t, owner, placedDomain, uniform)
				_, a := private(t, store)
				a.Claims = claims
				deleting := begin(t, a, scope, authorization.Deletion)
				short, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				receipt, err := offer(short, a, tc.env)
				if err != nil {
					t.Fatalf("accepting during a deletion = %v", err)
				}
				if again, err := offer(short, a, tc.env); err != nil || again != receipt {
					t.Fatalf("retrying the acceptance = %+v, %v; want %+v", again, err, receipt)
				}
				if err := a.ReplayGuard(t.Context(), receiptOf(t, a, tc.env, receipt), func(context.Context) error {
					t.Error("replay crossed the pending deletion")
					return nil
				}); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("replay during the deletion = %v", err)
				}
				if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("serving during the deletion = %v", err)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				store, err = inbox.Open(t.Context(), options(dir))
				if err != nil {
					t.Fatal(err)
				}
				owner.Backend = store
				if record := receiptOf(t, owner, tc.env, receipt); record.Outcome.Resolved() || len(record.Payload) == 0 {
					t.Fatalf("reopened record = %+v", record.Outcome)
				}
				if err := owner.Complete(t.Context(), deleting, []inbox.Change{{Namespace: "verified", Key: deleting.ID, Data: []byte("done")}}); err != nil {
					t.Fatal(err)
				}
				replayRecord(t, owner, receiptOf(t, owner, tc.env, receipt))
				if record := receiptOf(t, owner, tc.env, receipt); !record.Outcome.Resolved() {
					t.Fatalf("replay after the deletion = %+v", record.Outcome)
				}
				pending, err := owner.Pending(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				for _, f := range pending {
					if f.Kind == authorization.Deletion {
						if got, err := owner.DeletionReceipt(t.Context(), f); err != nil || got != receipt {
							t.Fatalf("second removal's receipt = %+v, %v", got, err)
						}
					}
				}
			})
		}
	}
}

// TestArrivalsNeverDelayDeletion keeps appends that began under a deletion from
// holding up that deletion's retry, and concurrent removals from each other.
func TestArrivalsNeverDelayDeletion(t *testing.T) {
	_, a := open(t)
	begin(t, a, "*", authorization.Deletion)
	finish := make(chan struct{})
	results := make(chan error, 4)
	accepting := func(sequence uint64, env ingress.Envelope) chan struct{} {
		inside := make(chan struct{})
		go func() {
			_, err := a.AdmissionGuard(t.Context(), env, func(context.Context) (inbox.Receipt, error) {
				close(inside)
				<-finish
				return inbox.Receipt{ID: fmt.Sprint(sequence), Sequence: sequence}, nil
			})
			results <- err
		}()
		return inside
	}
	for _, inside := range []chan struct{}{accepting(1, said("open")), accepting(2, narrow("open", "1"))} {
		select {
		case <-inside:
		case <-time.After(5 * time.Second):
			t.Fatal("an arrival did not reach its append")
		}
	}
	accepting(3, removal("open-1"))
	accepting(4, removal("open-2"))
	retry := make(chan error, 1)
	go func() { _, err := a.Begin(t.Context(), "change", "*", authorization.Deletion); retry <- err }()
	select {
	case err := <-retry:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("arrivals held up a pending deletion's retry")
	}
	close(finish)
	for range 4 {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("an arrival did not finish")
		}
	}
}

// TestAbandonedAcceptancesNeedNoSender ends acceptances before they bind their fence
// and recovers each from what storage holds.
func TestAbandonedAcceptancesNeedNoSender(t *testing.T) {
	for _, kind := range []string{"change", "removal"} {
		env := narrow("lost", "1")
		if kind == "removal" {
			env = removal("lost")
		}
		for _, tc := range []struct {
			name    string
			abandon func(t *testing.T, a authorization.Authority)
			durable bool
		}{
			{"canceled while draining", func(t *testing.T, a authorization.Authority) {
				stamp, err := a.Snapshot(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				permit, err := a.Publish(t.Context(), stamp)
				if err != nil {
					t.Fatal(err)
				}
				short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				if _, err := offer(short, a, env); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("draining acceptance = %v", err)
				}
				if err := permit.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			}, false},
			{"refused by storage", func(t *testing.T, a authorization.Authority) {
				if _, err := a.AdmissionGuard(t.Context(), env, func(context.Context) (inbox.Receipt, error) {
					return inbox.Receipt{}, inbox.ErrCapacity
				}); !errors.Is(err, inbox.ErrCapacity) {
					t.Fatal(err)
				}
			}, false},
			{"response lost", func(t *testing.T, a authorization.Authority) {
				if _, err := a.AdmissionGuard(t.Context(), env, func(ctx context.Context) (inbox.Receipt, error) {
					if _, err := offerAppend(ctx, a, env); err != nil {
						return inbox.Receipt{}, err
					}
					return inbox.Receipt{}, inbox.ErrStorage
				}); !errors.Is(err, inbox.ErrStorage) {
					t.Fatal(err)
				}
			}, true},
		} {
			t.Run(kind+" "+tc.name, func(t *testing.T) {
				store, a := open(t)
				a.Claims = claims
				tc.abandon(t, a)
				if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("serving after the abandoned acceptance = %v", err)
				}
				for range 2 {
					if err := a.SettleAbandoned(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("settling alone reopened serving: %v", err)
				}
				if _, err := a.VerificationGuard(t.Context()); err != nil {
					t.Fatalf("an ended acceptance still blocks verification: %v", err)
				}
				pending, err := a.Pending(t.Context())
				if err != nil || len(pending) != 1 {
					t.Fatalf("fences = %+v, %v", pending, err)
				}
				fence := pending[0]
				if tc.durable {
					stats, err := store.Stats(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					records, err := store.PendingThrough(t.Context(), stats.Sequence, 0, 10)
					if err != nil || len(records) != 1 {
						t.Fatalf("records = %d, %v", len(records), err)
					}
					if kind == "removal" {
						if _, err := a.DeletionReceipt(t.Context(), fence); !errors.Is(err, authorization.ErrUnsafe) {
							t.Fatalf("an unreplayed removal proved itself: %v", err)
						}
					}
					replayRecord(t, a, records[0])
				}
				if kind == "removal" {
					if receipt, err := a.DeletionReceipt(t.Context(), fence); err != nil || (receipt != inbox.Receipt{}) != tc.durable {
						t.Fatalf("abandoned removal = %+v, %v", receipt, err)
					}
				} else if settled, err := a.SourceCompletions(t.Context()); err != nil || len(settled) != 1 || settled[0].Fence != fence {
					t.Fatalf("settled = %+v, %v", settled, err)
				}
				if tc.durable {
					return
				}
				if _, err := offer(t.Context(), a, env); err != nil {
					t.Fatalf("the sender's later retry = %v", err)
				}
				if err := a.Complete(t.Context(), fence, []inbox.Change{{Namespace: "verified", Key: fence.ID, Data: []byte("done")}}); err != nil {
					t.Fatal(err)
				}
				if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("the retry was accepted without a fence: %v", err)
				}
			})
		}
	}
}

func TestRunningAndRemoteAcceptancesAreNotAbandoned(t *testing.T) {
	for _, held := range []string{"running", "unfinished callback of a client"} {
		t.Run(held, func(t *testing.T) {
			store, owner := open(t)
			accepting := owner
			if held != "running" {
				_, accepting = private(t, store)
			}
			inside, finish := make(chan struct{}), make(chan struct{})
			result := make(chan error, 1)
			go func() {
				_, err := accepting.AdmissionGuard(t.Context(), removal("open"), func(ctx context.Context) (inbox.Receipt, error) {
					close(inside)
					<-finish
					if held != "running" {
						return inbox.Receipt{}, inbox.ErrStorage
					}
					return offerAppend(ctx, accepting, removal("open"))
				})
				result <- err
			}()
			<-inside
			before, err := owner.Pending(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := owner.SettleAbandoned(t.Context()); err != nil {
				t.Fatal(err)
			}
			close(finish)
			if err := <-result; (err != nil) != (held != "running") {
				t.Fatal(err)
			}
			if err := owner.SettleAbandoned(t.Context()); err != nil {
				t.Fatal(err)
			}
			after, err := owner.Pending(t.Context())
			if err != nil || len(after) != 1 || after[0] != before[0] {
				t.Fatalf("fences = %+v, %v; want %+v", after, err, before)
			}
			if _, err := owner.DeletionReceipt(t.Context(), after[0]); err == nil {
				t.Fatal("an unresolved removal proved itself")
			}
		})
	}
}

// TestKilledAcceptanceIsRecoveredOnRestart kills the owner on both sides of its append.
func TestKilledAcceptanceIsRecoveredOnRestart(t *testing.T) {
	for _, work := range []string{"unappended acceptance", "appended acceptance", "unappended removal", "appended removal"} {
		t.Run(work, func(t *testing.T) {
			dir := t.TempDir()
			killHolder(t, dir, work)
			store, err := inbox.Open(t.Context(), options(dir))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			a := authorization.Authority{Backend: store, Digest: "digest"}.WithSources([]connector.SourceConfig{{ID: "source"}})
			if err := a.RecoverOwner(t.Context(), "test", nil); err != nil {
				t.Fatal(err)
			}
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := a.SettleAbandoned(t.Context()); err != nil {
				t.Fatal(err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 1 {
				t.Fatalf("fences = %+v, %v", pending, err)
			}
			stats, err := store.Stats(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			switch work {
			case "unappended acceptance":
				if settled, err := a.SourceCompletions(t.Context()); err != nil || len(settled) != 1 || settled[0].Fence != pending[0] {
					t.Fatalf("settled = %+v, %v", settled, err)
				}
			case "unappended removal":
				if _, err := a.DeletionReceipt(t.Context(), pending[0]); err != nil {
					t.Fatal(err)
				}
			case "appended acceptance":
				replayThrough(t, a, stats.Sequence)
				if settled, err := a.SourceCompletions(t.Context()); err != nil || len(settled) != 1 || settled[0].Receipt.Sequence != stats.Sequence {
					t.Fatalf("settled = %+v, %v", settled, err)
				}
			case "appended removal":
				replayThrough(t, a, stats.Sequence)
				if receipt, err := a.DeletionReceipt(t.Context(), pending[0]); err != nil || receipt.Sequence != stats.Sequence {
					t.Fatalf("removal = %+v, %v", receipt, err)
				}
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("recovery reopened serving: %v", err)
			}
		})
	}
}
