package authorization_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestReplayRecoversOnlyFinishedAcceptanceReservations(t *testing.T) {
	for _, name := range []string{"finished callback", "running callback"} {
		t.Run(name, func(t *testing.T) {
			store, _ := open(t)
			_, a := private(t, store)
			env := ingress.Envelope{Kind: "ingest.event", Source: "source", Caller: "sender", Identity: "lost-acceptance", Payload: []byte(`{"kind":"issue"}`)}
			raw, err := json.Marshal(env)
			if err != nil {
				t.Fatal(err)
			}
			accepted := make(chan inbox.Receipt, 1)
			release := make(chan struct{})
			returned := make(chan error, 1)
			callbackCtx, cancelCallback := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			go func() {
				_, err := a.AdmissionGuard(callbackCtx, env, func(ctx context.Context) (inbox.Receipt, error) {
					receipt, err := a.Backend.Append(ctx, inbox.AppendRequest{Kind: env.Kind, Owner: ingress.Owner(env.Source, env.Caller), Identity: env.Identity, Payload: raw})
					accepted <- receipt
					if err != nil {
						return receipt, err
					}
					if name == "running callback" {
						<-release
						return receipt, nil
					}
					return inbox.Receipt{}, inbox.ErrStorage
				})
				returned <- err
			}()
			t.Cleanup(func() {
				defer cancelCallback()
				close(release)
				if name == "running callback" {
					select {
					case err := <-returned:
						if err != nil {
							t.Error(err)
						}
					case <-time.After(5 * time.Second):
						t.Error("acceptance callback did not join")
					}
				}
			})
			var receipt inbox.Receipt
			select {
			case receipt = <-accepted:
			case <-time.After(5 * time.Second):
				t.Fatal("acceptance did not reach the durable boundary")
			}
			if name == "finished callback" {
				if err := <-returned; !errors.Is(err, inbox.ErrStorage) {
					t.Fatalf("lost acceptance response = %v", err)
				}
			}
			record, err := a.Backend.LookupReceipt(t.Context(), ingress.Owner(env.Source, env.Caller), receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.ReplayGuard(t.Context(), record, func(ctx context.Context) error {
				return a.Backend.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored"}})
			}); err != nil {
				t.Fatal(err)
			}
			ready, err := a.SourceCompletions(t.Context())
			if err != nil || len(ready) != 1 || ready[0].Receipt != receipt {
				t.Fatalf("replay recovered source binding = %+v, %v", ready, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			_, err = a.Begin(ctx, "delete", "*", authorization.Deletion)
			if name == "running callback" {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("replay retired a running acceptance reservation: %v", err)
				}
			} else if err != nil {
				t.Fatalf("confirmed replay left finished acceptance blocking deletion: %v", err)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("recovered source work authorized derived content: %v", err)
			}
		})
	}
}
