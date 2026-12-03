package inbox

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// OpenRetained opens existing storage bound to opts without ever creating it.
func OpenRetained(ctx context.Context, opts Options) (*Store, error) {
	if _, err := os.Lstat(filepath.Join(opts.Directory, "inbox.db")); err != nil {
		return nil, storage("reading retained inbox file", err)
	}
	return Open(ctx, opts)
}

// Rebind moves exclusively owned storage to another configuration digest, or
// renews it under its own, together with batch's changes in one transaction.
// It runs only under the commit barrier and advances the ownership fence, so every
// earlier assignment and outstanding commit reservation is excluded. Records,
// receipts, identities, outcomes and unnamed state are untouched. An interrupted
// or uncertain call leaves the store entirely before or entirely after the move.
func (s *Store) Rebind(ctx context.Context, digest string, batch Batch) error {
	if digest == "" || len(batch.Appends) != 0 || batch.Fence != 0 || len(batch.Changes) == 0 {
		return ErrInvalid
	}
	select {
	case s.handoff <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.handoff }()
	s.mu.RLock()
	barrier := s.barrier
	s.mu.RUnlock()
	if barrier == nil {
		return ErrRecovery
	}
	err := barrier(ctx, s.opts.Deployment, func() error {
		return s.write(ctx, 0, func(tx *transaction) error {
			fence := number(tx.Tx, "fence")
			if fence == ^uint64(0) {
				return ErrCapacity
			}
			if _, err := s.accept(tx, batch); err != nil {
				return err
			}
			if err := tx.supersedeCommits(); err != nil {
				return err
			}
			if err := tx.setNumber("handoff", 0); err != nil {
				return err
			}
			if err := tx.setNumber("fence", fence+1); err != nil {
				return err
			}
			return tx.put("meta", []byte("digest"), []byte(digest))
		})
	})
	if err != nil {
		return fmt.Errorf("rebinding durable storage: %w", err)
	}
	return nil
}
