package control_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestCommitReservationsSurviveReopenAndRefuseUnsafeReplacement(t *testing.T) {
	for _, action := range []string{"ownership", "assignment"} {
		t.Run(action, func(t *testing.T) {
			opts := options(t.TempDir())
			s, err := inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			fence, err := s.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker", Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			v, err := control.Put(t.Context(), s, control.Assignments, a.Participant, 0, fence, a)
			if err != nil {
				t.Fatal(err)
			}
			req := inbox.CommitRequest{ID: "transaction", Fence: fence, Participant: a.Participant, AssignmentID: a.ID, AssignmentVersion: v}
			permit, err := s.ReserveCommit(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			retry, err := s.ReserveCommit(t.Context(), req)
			if err != nil || retry != permit {
				t.Fatalf("reservation retry = %+v, %v", retry, err)
			}
			replace := func() error {
				if action == "ownership" {
					_, err := s.AcquireFence(t.Context(), "replacement")
					return err
				}
				_, err := control.Put(t.Context(), s, control.Assignments, a.Participant, v, fence, control.Assignment{})
				return err
			}
			if err := replace(); !errors.Is(err, inbox.ErrRecovery) {
				t.Fatalf("unrecoverable replacement = %v", err)
			}
			stats, err := s.Stats(t.Context())
			if err != nil || !stats.Handoff || stats.Fence != fence || stats.Reservations != 1 {
				t.Fatalf("blocked handoff = %+v, %v", stats, err)
			}
			if err := s.ValidateCommit(t.Context(), permit); !errors.Is(err, inbox.ErrFenced) {
				t.Fatalf("gated transaction = %v", err)
			}
			if _, err := s.ReserveCommit(t.Context(), req); !errors.Is(err, inbox.ErrFenced) {
				t.Fatalf("gated reservation = %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := replace(); !errors.Is(err, inbox.ErrRecovery) {
				t.Fatalf("reopened replacement forgot barrier: %v", err)
			}
			s.SetCommitBarrier(func(_ context.Context, _ string, _ func() error) error { return errors.New("database unavailable") })
			if err := replace(); err == nil {
				t.Fatal("replacement ignored unavailable database")
			}
			stats, err = s.Stats(t.Context())
			if err != nil || !stats.Handoff || stats.Fence != fence || stats.Reservations != 1 {
				t.Fatalf("failed recovery = %+v, %v", stats, err)
			}
			if err := s.ReleaseCommit(t.Context(), permit); err != nil {
				t.Fatal(err)
			}
			if err := s.ReleaseCommit(t.Context(), permit); err != nil {
				t.Fatal(err)
			}
			if err := replace(); err == nil {
				t.Fatal("incomplete handoff skipped authoritative exclusion after release")
			}
		})
	}
}
