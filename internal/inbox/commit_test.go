package inbox_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestCommitAdmissionCostIsIndependentOfFinishedCommits(t *testing.T) {
	store := controltest.Open(t)
	fence, err := store.AcquireFence(t.Context(), "owner")
	if err != nil {
		t.Fatal(err)
	}
	a := control.Assignment{ID: "work", WindowID: "window", Participant: "writer", Stage: control.Ingest, Fence: fence, ExpiresAt: time.Now().Add(time.Hour)}
	version, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	commit := func() {
		n++
		permit, err := store.ReserveCommit(t.Context(), inbox.CommitRequest{ID: fmt.Sprintf("transaction-%06d", n), Fence: fence, Participant: a.Participant, AssignmentID: a.ID, AssignmentVersion: version})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.ValidateCommit(t.Context(), permit); err != nil {
			t.Fatal(err)
		}
		if err := store.ReleaseCommit(t.Context(), permit); err != nil {
			t.Fatal(err)
		}
	}
	first := testing.AllocsPerRun(10, commit)
	for range 300 {
		commit()
	}
	later := testing.AllocsPerRun(10, commit)
	if later > 2*first {
		t.Fatalf("a commit allocates %.0f times after %d finished commits, %.0f at first", later, n, first)
	}
	stats, err := store.Stats(t.Context())
	if err != nil || stats.Reservations != 0 {
		t.Fatalf("finished commits left %d reservations, %v", stats.Reservations, err)
	}
}

func TestCommitReservationsAreCountedAcrossReopenAndReplacement(t *testing.T) {
	opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "config", MaxBytes: 1 << 20, MaxPending: 16, MaxPayload: 1 << 12, OutcomeRetention: time.Hour}
	store, err := inbox.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	fence, err := store.AcquireFence(t.Context(), "owner")
	if err != nil {
		t.Fatal(err)
	}
	a := control.Assignment{ID: "work", WindowID: "window", Participant: "writer", Stage: control.Ingest, Fence: fence, ExpiresAt: time.Now().Add(time.Hour)}
	version, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a)
	if err != nil {
		t.Fatal(err)
	}
	var permits []inbox.CommitPermit
	for _, id := range []string{"one", "two", "three"} {
		permit, err := store.ReserveCommit(t.Context(), inbox.CommitRequest{ID: id, Fence: fence, Participant: a.Participant, AssignmentID: a.ID, AssignmentVersion: version})
		if err != nil {
			t.Fatal(err)
		}
		permits = append(permits, permit)
	}
	reservations := func(want int) {
		t.Helper()
		stats, err := store.Stats(t.Context())
		if err != nil || stats.Reservations != want {
			t.Fatalf("reservations = %d, want %d, %v", stats.Reservations, want, err)
		}
	}
	reservations(3)
	for range 2 {
		if err := store.ReleaseCommit(t.Context(), permits[0]); err != nil {
			t.Fatal(err)
		}
		reservations(2)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if store, err = inbox.Open(t.Context(), opts); err != nil {
		t.Fatal(err)
	}
	reservations(2)
	for _, permit := range permits[1:] {
		if err := store.ReleaseCommit(t.Context(), permit); err != nil {
			t.Fatal(err)
		}
	}
	reservations(0)
	if _, err := control.Put(t.Context(), store, control.Assignments, a.Participant, version, fence, control.Assignment{}); err != nil {
		t.Fatalf("replacing an assignment with no outstanding commit: %v", err)
	}
	if err := store.ReleaseCommit(t.Context(), permits[2]); err != nil {
		t.Fatalf("a release repeated after the replacement: %v", err)
	}
	reservations(0)
	if err := store.ValidateCommit(t.Context(), permits[2]); err == nil {
		t.Fatal("a superseded commit was validated")
	}
}
