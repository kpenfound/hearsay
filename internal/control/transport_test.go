package control_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestCommittedResponseLoss(t *testing.T) {
	for _, operation := range []string{"append", "records and checkpoint", "stage completion", "commit reservation", "commit validation", "commit release", "ownership"} {
		t.Run(operation, func(t *testing.T) {
			s, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			var req inbox.CommitRequest
			var permit inbox.CommitPermit
			if operation == "commit reservation" || operation == "commit validation" || operation == "commit release" {
				fence, err := s.AcquireFence(t.Context(), "owner")
				if err != nil {
					t.Fatal(err)
				}
				a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker", Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
				v, err := control.Put(t.Context(), s, control.Assignments, a.Participant, 0, fence, a)
				if err != nil {
					t.Fatal(err)
				}
				req = inbox.CommitRequest{ID: "transaction", Fence: fence, Participant: a.Participant, AssignmentID: a.ID, AssignmentVersion: v}
				if operation != "commit reservation" {
					permit, err = s.ReserveCommit(t.Context(), req)
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			h, err := control.NewHandler(control.ServerOptions{Backend: s,
				Identity:    control.Identity{Deployment: "test", ConfigDigest: "digest"},
				Credentials: map[string]control.Access{serviceToken: {Service: true}}, MaxRequestBytes: 4096})
			if err != nil {
				t.Fatal(err)
			}
			var dropped atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !dropped.Swap(true) {
					result := httptest.NewRecorder()
					h.ServeHTTP(result, r)
					if result.Code != http.StatusOK {
						t.Errorf("operation did not commit before response loss: %s", result.Body.String())
					}
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Errorf("dropping committed response: %v", err)
						return
					}
					_ = conn.Close()
					return
				}
				h.ServeHTTP(w, r)
			}))
			defer server.Close()
			c := client(t, server.URL, serviceToken)
			switch operation {
			case "append":
				if receipt, err := c.Append(t.Context(), appendRequest("one")); err == nil || receipt.ID != "" {
					t.Fatalf("lost response = %+v, %v", receipt, err)
				}
				receipt, err := c.Append(t.Context(), appendRequest("one"))
				if err != nil || receipt.Sequence != 1 {
					t.Fatalf("retry = %+v, %v", receipt, err)
				}
				record, err := c.LookupReceipt(t.Context(), "alice", receipt.ID)
				if err != nil || record.Identity != "one" {
					t.Fatalf("recovered identity = %+v, %v", record, err)
				}
			case "records and checkpoint":
				change, err := control.Change("cursor", "source", 0, control.Checkpoint{Cursor: "next"})
				if err != nil {
					t.Fatal(err)
				}
				batch := inbox.Batch{Appends: []inbox.AppendRequest{appendRequest("one")}, Changes: []inbox.Change{change}}
				if _, err := c.Accept(t.Context(), batch); err == nil {
					t.Fatal("lost batch response was acknowledged")
				}
				if _, err := c.Accept(t.Context(), batch); !errors.Is(err, inbox.ErrConflict) {
					t.Fatalf("uncertain checkpoint retry = %v", err)
				}
				state, err := control.Read[control.Checkpoint](t.Context(), c, "cursor", "source")
				if err != nil || state.Version != 1 || state.Value.Cursor != "next" {
					t.Fatalf("recovered checkpoint = %+v, %v", state, err)
				}
			case "ownership":
				if _, err := c.AcquireFence(t.Context(), "owner"); err == nil {
					t.Fatal("lost ownership response was acknowledged")
				}
				fence, err := c.AcquireFence(t.Context(), "owner")
				if err != nil || fence != 1 {
					t.Fatalf("ownership retry = %d, %v", fence, err)
				}
			case "commit reservation":
				if _, err := c.ReserveCommit(t.Context(), req); err == nil {
					t.Fatal("lost reservation response was acknowledged")
				}
				first, err := c.ReserveCommit(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				again, err := c.ReserveCommit(t.Context(), req)
				if err != nil || first != again {
					t.Fatalf("reservation retry = %+v, %v", again, err)
				}
				stats, err := c.Stats(t.Context())
				if err != nil || stats.Reservations != 1 {
					t.Fatalf("uncertain reservation = %+v, %v", stats, err)
				}
			case "commit validation":
				if err := c.ValidateCommit(t.Context(), permit); err == nil {
					t.Fatal("lost validation response was acknowledged")
				}
				if err := c.ValidateCommit(t.Context(), permit); err != nil {
					t.Fatal(err)
				}
			case "commit release":
				if err := c.ReleaseCommit(t.Context(), permit); err == nil {
					t.Fatal("lost release response was acknowledged")
				}
				if err := c.ReleaseCommit(t.Context(), permit); err != nil {
					t.Fatal(err)
				}
				stats, err := c.Stats(t.Context())
				if err != nil || stats.Reservations != 0 {
					t.Fatalf("released reservation = %+v, %v", stats, err)
				}
				if err := c.ValidateCommit(t.Context(), permit); !errors.Is(err, inbox.ErrFenced) {
					t.Fatalf("finished reservation was reusable: %v", err)
				}
			case "stage completion":
				completion := control.Completion{AssignmentID: "work", WindowID: "window", Participant: "worker", Complete: true}
				if _, err := control.Put(t.Context(), c, "completion", "work", 0, 0, completion); err == nil {
					t.Fatal("lost completion response was acknowledged")
				}
				version, err := control.Put(t.Context(), c, "completion", "work", 0, 0, completion)
				if err != nil || version != 1 {
					t.Fatalf("completion retry = %d, %v", version, err)
				}
				completion.Complete = false
				if _, err := control.Put(t.Context(), c, "completion", "work", 0, 0, completion); !errors.Is(err, inbox.ErrConflict) {
					t.Fatalf("conflicting completion = %v", err)
				}
			}
			stats, err := c.Stats(t.Context())
			wantSequence := uint64(1)
			if operation != "append" && operation != "records and checkpoint" {
				wantSequence = 0
			}
			if err != nil || stats.Sequence != wantSequence || stats.Pending != int(wantSequence) {
				t.Fatalf("response loss multiplied acceptance: %+v, %v", stats, err)
			}
		})
	}
}

type observedWait struct {
	inbox.Backend
	entered chan struct{}
}

func (b observedWait) WaitState(ctx context.Context, namespace, key string, after uint64) (inbox.State, error) {
	close(b.entered)
	return b.Backend.WaitState(ctx, namespace, key, after)
}

func TestOwnerShutdownCancelsActiveWait(t *testing.T) {
	t.Run("established private state subscription", func(t *testing.T) {
		s, err := inbox.Open(t.Context(), options(t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		entered := make(chan struct{})
		h, err := control.NewHandler(control.ServerOptions{Backend: observedWait{Backend: s, entered: entered},
			Identity:    control.Identity{Deployment: "test", ConfigDigest: "digest"},
			Credentials: map[string]control.Access{serviceToken: {Service: true}}, MaxRequestBytes: 4096})
		if err != nil {
			t.Fatal(err)
		}
		var lc net.ListenConfig
		listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- control.Serve(ctx, listener, h) }()
		c := client(t, "http://"+listener.Addr().String(), serviceToken)
		waited := make(chan error, 1)
		go func() {
			_, err := c.WaitState(t.Context(), "assignment", "worker", 0)
			waited <- err
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("private subscription did not enter the owner")
		}
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("owner did not wait for its active subscription to stop")
		}
		select {
		case err := <-waited:
			if err == nil {
				t.Fatal("shutdown acknowledged an absent assignment")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("client subscription did not stop")
		}
	})
}
