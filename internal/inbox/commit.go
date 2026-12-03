package inbox

import (
	"context"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

type commitEntry struct {
	Permit   CommitPermit `json:"permit"`
	Finished bool         `json:"finished"`
}

type commitLedger struct {
	Epoch   uint64                 `json:"epoch"`
	Entries map[string]commitEntry `json:"entries"`
}

func loadCommits(tx *bolt.Tx) (commitLedger, error) {
	ledger := commitLedger{Entries: map[string]commitEntry{}}
	if v := tx.Bucket([]byte("meta")).Get([]byte("commits")); v != nil {
		if err := decode(v, &ledger); err != nil {
			return ledger, err
		}
	}
	if ledger.Entries == nil {
		return ledger, ErrStorage
	}
	return ledger, nil
}

func (l commitLedger) active() int {
	n := 0
	for _, r := range l.Entries {
		if !r.Finished {
			n++
		}
	}
	return n
}

func saveCommits(tx *bolt.Tx, ledger commitLedger) error {
	return putJSON(tx.Bucket([]byte("meta")), []byte("commits"), ledger)
}

// SetCommitBarrier installs the deployment's authoritative exclusion boundary before serving.
func (s *Store) SetCommitBarrier(barrier CommitBarrier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.barrier = barrier
}

func (s *Store) transition(ctx context.Context, check func(*bolt.Tx) (bool, error), apply func(*bolt.Tx) error) error {
	select {
	case s.handoff <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.handoff }()
	pending := false
	finish := func(tx *bolt.Tx) error {
		ledger, err := loadCommits(tx)
		if err != nil {
			return err
		}
		if ledger.Epoch == ^uint64(0) {
			return ErrCapacity
		}
		if err := apply(tx); err != nil {
			return err
		}
		if err := saveCommits(tx, commitLedger{Epoch: ledger.Epoch + 1, Entries: map[string]commitEntry{}}); err != nil {
			return err
		}
		return setNumber(tx, "handoff", 0)
	}
	err := s.write(ctx, 0, func(tx *bolt.Tx) error {
		changed, err := check(tx)
		if err != nil {
			return err
		}
		ledger, err := loadCommits(tx)
		if err != nil {
			return err
		}
		if number(tx, "handoff") != 0 || (changed && ledger.active() > 0) {
			pending = true
			return setNumber(tx, "handoff", 1)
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
		return s.write(ctx, 0, func(tx *bolt.Tx) error {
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
	err := s.write(ctx, r.Fence, func(tx *bolt.Tx) error {
		if err := checkCommitAssignment(tx, r); err != nil {
			return err
		}
		ledger, err := loadCommits(tx)
		if err != nil {
			return err
		}
		permit = CommitPermit{CommitRequest: r, Deployment: s.opts.Deployment, Epoch: ledger.Epoch}
		if prior, ok := ledger.Entries[r.ID]; ok {
			if prior.Permit != permit || prior.Finished {
				return ErrFenced
			}
			return nil
		}
		ledger.Entries[r.ID] = commitEntry{Permit: permit}
		return saveCommits(tx, ledger)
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
		ledger, err := loadCommits(tx)
		if err != nil {
			return err
		}
		entry, ok := ledger.Entries[p.ID]
		if !ok || entry.Permit != p || entry.Finished {
			return ErrFenced
		}
		return nil
	})
}

// ReleaseCommit records known transaction completion; uncertainty must retain the reservation.
func (s *Store) ReleaseCommit(ctx context.Context, p CommitPermit) error {
	return s.write(ctx, 0, func(tx *bolt.Tx) error {
		ledger, err := loadCommits(tx)
		if err != nil {
			return err
		}
		entry, ok := ledger.Entries[p.ID]
		if !ok {
			if p.Deployment == s.opts.Deployment && p.Epoch < ledger.Epoch {
				return nil
			}
			return ErrFenced
		}
		if entry.Permit != p {
			return ErrFenced
		}
		entry.Finished = true
		ledger.Entries[p.ID] = entry
		return saveCommits(tx, ledger)
	})
}
