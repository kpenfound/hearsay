package inbox_test

import (
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestAssignmentEvidenceDoesNotSupersedeCommitAdmission(t *testing.T) {
	for _, name := range []string{"read evidence", "stale evidence", "evidence payload", "assignment replacement"} {
		t.Run(name, func(t *testing.T) {
			store := controltest.Open(t)
			fence, err := store.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "work", WindowID: "window", Participant: "writer", Stage: control.Distill, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			version, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a)
			if err != nil {
				t.Fatal(err)
			}
			permit, err := store.ReserveCommit(t.Context(), inbox.CommitRequest{ID: "transaction", Fence: fence, Participant: a.Participant, AssignmentID: a.ID, AssignmentVersion: version})
			if err != nil {
				t.Fatal(err)
			}
			evidence := inbox.Change{Namespace: control.Assignments, Key: a.Participant, Expected: version, CheckOnly: true}
			var want error
			switch name {
			case "stale evidence":
				evidence.Expected++
				want = inbox.ErrConflict
			case "evidence payload":
				evidence.Data = []byte("{}")
				want = inbox.ErrInvalid
			case "assignment replacement":
				evidence.CheckOnly = false
				evidence.Data = []byte("{}")
				want = inbox.ErrRecovery
			}
			_, err = store.Accept(t.Context(), inbox.Batch{Fence: fence, Changes: []inbox.Change{
				evidence, {Namespace: "security-proof", Key: "verified", Data: []byte("{}")},
			}})
			if !errors.Is(err, want) {
				t.Fatalf("evidence transaction = %v, want %v", err, want)
			}
			proof, err := store.LoadState(t.Context(), "security-proof", "verified")
			if err != nil {
				t.Fatal(err)
			}
			if (proof.Version != 0) != (want == nil) {
				t.Fatalf("evidence refusal committed partial proof: %+v", proof)
			}
			if name == "assignment replacement" {
				if err := store.ValidateCommit(t.Context(), permit); !errors.Is(err, inbox.ErrFenced) {
					t.Fatalf("incomplete handoff admitted old commit: %v", err)
				}
				return
			}
			if err := store.ValidateCommit(t.Context(), permit); err != nil {
				t.Fatalf("evidence changed commit eligibility: %v", err)
			}
			assignment, err := store.LoadState(t.Context(), control.Assignments, a.Participant)
			if err != nil || assignment.Version != version {
				t.Fatalf("evidence advanced assignment version: %+v, %v", assignment, err)
			}
		})
	}
}
