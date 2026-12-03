package authorization_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

var interrupted = ingress.Envelope{Kind: "ingest.event", Source: "source", Caller: "sender", Identity: "interrupted", Payload: []byte(`{"kind":"issue"}`)}

func appendInterrupted(ctx context.Context, store inbox.Backend) (inbox.Receipt, error) {
	raw, err := json.Marshal(interrupted)
	if err != nil {
		return inbox.Receipt{}, err
	}
	return store.Append(ctx, inbox.AppendRequest{Kind: interrupted.Kind, Owner: ingress.Owner(interrupted.Source, interrupted.Caller), Identity: interrupted.Identity, Payload: raw})
}

// TestAuthorizationHolderProcess holds one reservation inside the owner until killed.
func TestAuthorizationHolderProcess(t *testing.T) {
	dir := os.Getenv("HEARSAY_AUTHORITY_HOLDER_DIRECTORY")
	if dir == "" {
		return
	}
	store, err := inbox.Open(t.Context(), options(dir))
	if err != nil {
		t.Fatal(err)
	}
	a := authorization.Authority{Backend: store, Digest: "digest"}
	if err := a.Initialize(t.Context()); err != nil {
		t.Fatal(err)
	}
	hold := func() {
		fmt.Fprintln(os.Stdout, "held")
		<-t.Context().Done()
	}
	switch os.Getenv("HEARSAY_AUTHORITY_HOLDER_WORK") {
	case "publication":
		stamp, err := a.Snapshot(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Publish(t.Context(), stamp); err != nil {
			t.Fatal(err)
		}
		hold()
	case "preparation":
		stamp, err := a.Snapshot(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.MutateAt(t.Context(), stamp); err != nil {
			t.Fatal(err)
		}
		hold()
	case "unappended acceptance":
		_, _ = a.AdmissionGuard(t.Context(), interrupted, func(context.Context) (inbox.Receipt, error) {
			hold()
			return inbox.Receipt{}, nil
		})
	case "appended acceptance":
		_, _ = a.AdmissionGuard(t.Context(), interrupted, func(ctx context.Context) (inbox.Receipt, error) {
			receipt, err := appendInterrupted(ctx, store)
			hold()
			return receipt, err
		})
	case "unappended removal":
		_, _ = a.AdmissionGuard(t.Context(), removal("lost"), func(context.Context) (inbox.Receipt, error) {
			hold()
			return inbox.Receipt{}, nil
		})
	case "appended removal":
		_, _ = a.AdmissionGuard(t.Context(), removal("lost"), func(ctx context.Context) (inbox.Receipt, error) {
			receipt, err := offerAppend(ctx, a, removal("lost"))
			hold()
			return receipt, err
		})
	case "replay":
		receipt, err := a.AdmissionGuard(t.Context(), interrupted, func(ctx context.Context) (inbox.Receipt, error) { return appendInterrupted(ctx, store) })
		if err != nil {
			t.Fatal(err)
		}
		record, err := store.LookupReceipt(t.Context(), ingress.Owner(interrupted.Source, interrupted.Caller), receipt.ID)
		if err != nil {
			t.Fatal(err)
		}
		_ = a.ReplayGuard(t.Context(), record, func(context.Context) error { hold(); return nil })
	}
}

func killHolder(t *testing.T, dir, work string) {
	t.Helper()
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAuthorizationHolderProcess$")
	command.Env = append(os.Environ(), "HEARSAY_AUTHORITY_HOLDER_DIRECTORY="+dir, "HEARSAY_AUTHORITY_HOLDER_WORK="+work)
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(output)
		scanner.Scan()
		ready <- scanner.Text()
	}()
	select {
	case line := <-ready:
		if line != "held" {
			t.Errorf("holder reported %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Error("holder did not reach its reservation")
	}
	_ = command.Process.Kill()
	_ = command.Wait()
}

func TestRestartRetiresReservationsOfTheDeadOwner(t *testing.T) {
	for _, tc := range []struct {
		work    string
		barrier bool
	}{
		{"publication", false}, {"preparation", false}, {"unappended acceptance", false}, {"appended acceptance", false}, {"replay", true},
	} {
		t.Run(tc.work, func(t *testing.T) {
			dir := t.TempDir()
			killHolder(t, dir, tc.work)
			store, err := inbox.Open(t.Context(), options(dir))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			a := authorization.Authority{Backend: store, Digest: "digest"}
			if err := a.RecoverOwner(t.Context(), "test", nil); err != nil {
				t.Fatal(err)
			}
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := a.VerificationGuard(t.Context()); (err != nil) != tc.barrier {
				t.Fatalf("quiescence before the commit barrier = %v", err)
			}
			crossed := 0
			barrier := func(_ context.Context, deployment string, transition func() error) error {
				crossed++
				if deployment != "test" {
					t.Errorf("barrier deployment = %q", deployment)
				}
				return transition()
			}
			for range 2 {
				if err := a.RecoverOwner(t.Context(), "test", barrier); err != nil {
					t.Fatal(err)
				}
			}
			if want := map[bool]int{true: 1}[tc.barrier]; crossed != want {
				t.Fatalf("commit barrier crossed %d times, want %d", crossed, want)
			}
			if _, err := a.VerificationGuard(t.Context()); err != nil {
				t.Fatalf("dead owner still blocks verification: %v", err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			accepted := tc.work != "publication" && tc.work != "preparation"
			if (len(pending) == 1) != accepted {
				t.Fatalf("recovery changed security fences: %+v", pending)
			}
			if !accepted {
				return
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("recovery reopened serving: %v", err)
			}
			receipt, err := a.AdmissionGuard(t.Context(), interrupted, func(ctx context.Context) (inbox.Receipt, error) { return appendInterrupted(ctx, store) })
			if err != nil {
				t.Fatalf("sender retry = %v", err)
			}
			record, err := store.LookupReceipt(t.Context(), ingress.Owner(interrupted.Source, interrupted.Caller), receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.ReplayGuard(t.Context(), record, func(ctx context.Context) error {
				return store.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored"}})
			}); err != nil {
				t.Fatal(err)
			}
			if ready, err := a.SourceCompletions(t.Context()); err != nil || len(ready) != 1 || ready[0].Receipt != receipt {
				t.Fatalf("recovered source completion = %+v, %v", ready, err)
			}
		})
	}
}

func TestOwnerRecoveryRetainsLiveAndClientReservations(t *testing.T) {
	for _, held := range []string{"live owner", "client"} {
		t.Run(held, func(t *testing.T) {
			store, owner := open(t)
			holder := owner
			if held == "client" {
				_, holder = private(t, store)
			}
			stamp, err := holder.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := holder.Publish(t.Context(), stamp); err != nil {
				t.Fatal(err)
			}
			if err := owner.RecoverOwner(t.Context(), "test", func(context.Context, string, func() error) error {
				t.Error("no replay needs the commit barrier")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := owner.VerificationGuard(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("recovery retired a reservation that may still be in use: %v", err)
			}
		})
	}
}

func TestInterruptedResyncAdmissionIsWalkedAgain(t *testing.T) {
	store, a := open(t)
	a = a.WithSources([]connector.SourceConfig{{ID: "source"}})
	resyncs := connector.LocalResyncs{Backend: store}
	crash := errors.New("crash")
	if err := a.ResyncAdmission(t.Context(), "source", "container", func(context.Context) error { return crash }); !errors.Is(err, crash) {
		t.Fatal(err)
	}
	for range 2 {
		if err := a.RecoverResyncs(t.Context(), resyncs.Owe); err != nil {
			t.Fatal(err)
		}
	}
	owed, err := resyncs.Resyncs(t.Context(), "source")
	if err != nil || len(owed) != 1 || !owed[0].Owed || owed[0].Generation != 1 {
		t.Fatalf("recovered obligation = %+v, %v", owed, err)
	}
	if _, err := resyncs.Finish(t.Context(), "source", owed[0]); err != nil {
		t.Fatal(err)
	}
	settled, err := resyncs.Resyncs(t.Context(), "source")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CompleteResync(t.Context(), "source", settled[0]); err != nil {
		t.Fatal(err)
	}
	if ready, err := a.SourceCompletions(t.Context()); err != nil || len(ready) != 1 {
		t.Fatalf("settled obligation = %+v, %v", ready, err)
	}
}
