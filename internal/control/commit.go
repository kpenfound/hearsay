package control

import (
	"context"
	"crypto/rand"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// CommitReservation retains admission until an outer authoritative transaction is known finished.
type CommitReservation struct {
	backend inbox.Backend
	Permit  inbox.CommitPermit
}

// ReserveCommit durably admits one outer transaction; synchronous contexts need no reservation.
func ReserveCommit(ctx context.Context) (*CommitReservation, error) {
	active, ok := ctx.Value(admissionKey{}).(admission)
	if !ok {
		return nil, ctx.Err()
	}
	if err := Check(ctx); err != nil {
		return nil, err
	}
	a := active.assignment
	permit, err := active.backend.ReserveCommit(ctx, inbox.CommitRequest{ID: rand.Text(), Fence: a.Value.Fence,
		Participant: a.Value.Participant, AssignmentID: a.Value.ID, AssignmentVersion: a.Version})
	if err != nil {
		return nil, err
	}
	return &CommitReservation{backend: active.backend, Permit: permit}, nil
}

// Validate checks admission while the business transaction holds commit exclusion.
func (r *CommitReservation) Validate(ctx context.Context) error {
	return r.backend.ValidateCommit(ctx, r.Permit)
}

// Finish records a confirmed commit or rollback, preserving identity on uncertain responses.
func (r *CommitReservation) Finish(ctx context.Context) error {
	return r.backend.ReleaseCommit(ctx, r.Permit)
}

// Admitted reports whether a context belongs to a coordinated stage.
func Admitted(ctx context.Context) bool {
	_, ok := ctx.Value(admissionKey{}).(admission)
	return ok
}
