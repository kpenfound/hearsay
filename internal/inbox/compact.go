package inbox

import (
	"context"
	"encoding/binary"

	bolt "go.etcd.io/bbolt"
)

// Compact drops resolved payload bytes through cutoff while retaining receipt isolation,
// original acceptance hashes and deterministic outcomes. Pending work is never removed.
// The caller supplies current cleanup evidence, checked in the same transaction.
func (s *Store) Compact(ctx context.Context, proof Batch, cutoff uint64) (int, error) {
	if len(proof.Changes) == 0 || len(proof.Appends) != 0 {
		return 0, ErrInvalid
	}
	for _, c := range proof.Changes {
		if !c.CheckOnly {
			return 0, ErrInvalid
		}
	}
	n := 0
	err := s.write(ctx, proof.Fence, func(tx *bolt.Tx) error {
		if _, err := s.accept(tx, proof); err != nil {
			return err
		}
		b := tx.Bucket([]byte("records"))
		cursor := b.Cursor()
		for k, v := cursor.First(); k != nil && binary.BigEndian.Uint64(k) <= cutoff; k, v = cursor.Next() {
			var r Record
			if err := decode(v, &r); err != nil {
				return err
			}
			if !r.Outcome.Resolved() || r.Redacted {
				continue
			}
			r.Payload, r.Redacted = nil, true
			if err := putJSON(b, k, r); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}
