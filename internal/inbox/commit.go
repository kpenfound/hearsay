package inbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	commitBucket  = "commits"
	commitEpoch   = "commit_epoch"
	activeCommits = "commits_active"
)

type commitEntry struct {
	Permit   CommitPermit `json:"permit"`
	Finished bool         `json:"finished"`
}

func loadCommit(tx *bolt.Tx, id string) (entry commitEntry, found bool, err error) {
	v := tx.Bucket([]byte(commitBucket)).Get([]byte(id))
	if v == nil {
		return commitEntry{}, false, nil
	}
	return entry, true, decode(v, &entry)
}

func (t *transaction) supersedeCommits() error {
	epoch := number(t.Tx, commitEpoch)
	if epoch == ^uint64(0) {
		return ErrCapacity
	}
	if err := t.clear(commitBucket); err != nil {
		return err
	}
	return errors.Join(t.setNumber(commitEpoch, epoch+1), t.setNumber(activeCommits, 0))
}

// SetCommitBarrier installs the deployment's authoritative exclusion boundary before serving.
func (s *Store) SetCommitBarrier(barrier CommitBarrier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.barrier = barrier
}

func (s *Store) transition(ctx context.Context, check func(*transaction) (bool, error), apply func(*transaction) error) error {
	select {
	case s.handoff <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.handoff }()
	pending := false
	finish := func(tx *transaction) error {
		if err := apply(tx); err != nil {
			return err
		}
		if err := tx.supersedeCommits(); err != nil {
			return err
		}
		return tx.setNumber("handoff", 0)
	}
	err := s.write(ctx, 0, func(tx *transaction) error {
		changed, err := check(tx)
		if err != nil {
			return err
		}
		if number(tx.Tx, "handoff") != 0 || (changed && number(tx.Tx, activeCommits) > 0) {
			pending = true
			return tx.setNumber("handoff", 1)
		}
		if changed {
			return finish(tx)
		}
		return apply(tx)
	})
	if err != nil || !pending {
		return err
	}
	s.mu.RLock()
	barrier := s.barrier
	s.mu.RUnlock()
	if barrier == nil {
		return ErrRecovery
	}
	err = barrier(ctx, s.opts.Deployment, func() error {
		return s.write(ctx, 0, func(tx *transaction) error {
			if _, err := check(tx); err != nil {
				return err
			}
			return finish(tx)
		})
	})
	if err != nil {
		return fmt.Errorf("recovering ownership commit reservations: %w", err)
	}
	return nil
}

func checkCommitAssignment(tx *bolt.Tx, r CommitRequest) error {
	if number(tx, "handoff") != 0 || number(tx, "fence") != r.Fence {
		return ErrFenced
	}
	var state State
	if v := tx.Bucket([]byte("state")).Get(joined(AssignmentNamespace, r.Participant)); v != nil {
		if err := decode(v, &state); err != nil {
			return err
		}
	}
	if state.Version == 0 || state.Version != r.AssignmentVersion {
		return ErrFenced
	}
	var assignment struct {
		ID        string    `json:"id"`
		Fence     uint64    `json:"fence"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := decode(state.Data, &assignment); err != nil {
		return err
	}
	if assignment.ID != r.AssignmentID || assignment.Fence != r.Fence || !time.Now().Before(assignment.ExpiresAt) {
		return ErrFenced
	}
	return nil
}

// ReserveCommit persists a stable identity before a transaction may acquire commit eligibility.
func (s *Store) ReserveCommit(ctx context.Context, r CommitRequest) (CommitPermit, error) {
	if !validKey(r.ID) || !validKey(r.Participant) || !validKey(r.AssignmentID) || r.Fence == 0 || r.AssignmentVersion == 0 {
		return CommitPermit{}, ErrInvalid
	}
	var permit CommitPermit
	err := s.write(ctx, r.Fence, func(tx *transaction) error {
		if err := checkCommitAssignment(tx.Tx, r); err != nil {
			return err
		}
		permit = CommitPermit{CommitRequest: r, Deployment: s.opts.Deployment, Epoch: number(tx.Tx, commitEpoch)}
		prior, found, err := loadCommit(tx.Tx, r.ID)
		if err != nil {
			return err
		}
		if found {
			if prior.Permit != permit || prior.Finished {
				return ErrFenced
			}
			return nil
		}
		if err := tx.putJSON(commitBucket, []byte(r.ID), commitEntry{Permit: permit}); err != nil {
			return err
		}
		return tx.setNumber(activeCommits, number(tx.Tx, activeCommits)+1)
	})
	if err != nil {
		return CommitPermit{}, err
	}
	return permit, nil
}

// ValidateCommit rechecks a reservation after its authoritative transaction lock is held.
func (s *Store) ValidateCommit(ctx context.Context, p CommitPermit) error {
	return s.read(ctx, func(tx *bolt.Tx) error {
		if err := checkCommitAssignment(tx, p.CommitRequest); err != nil {
			return err
		}
		entry, found, err := loadCommit(tx, p.ID)
		if err != nil {
			return err
		}
		if !found || entry.Permit != p || entry.Finished {
			return ErrFenced
		}
		return nil
	})
}

// ReleaseCommit records known transaction completion; uncertainty must retain the reservation.
func (s *Store) ReleaseCommit(ctx context.Context, p CommitPermit) error {
	return s.write(ctx, 0, func(tx *transaction) error {
		entry, found, err := loadCommit(tx.Tx, p.ID)
		if err != nil {
			return err
		}
		if !found {
			if p.Deployment == s.opts.Deployment && p.Epoch < number(tx.Tx, commitEpoch) {
				return nil
			}
			return ErrFenced
		}
		if entry.Permit != p {
			return ErrFenced
		}
		if entry.Finished {
			return nil
		}
		entry.Finished = true
		if err := tx.putJSON(commitBucket, []byte(p.ID), entry); err != nil {
			return err
		}
		return tx.setNumber(activeCommits, number(tx.Tx, activeCommits)-1)
	})
}
