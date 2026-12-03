package inbox

import (
	"encoding/binary"
	"encoding/json"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

func validate(tx *bolt.Tx) error {
	invalid := func() error { return fmt.Errorf("inconsistent durable inbox: %w", ErrStorage) }
	for _, key := range []string{"sequence", "pending", "fence", "handoff", commitEpoch, activeCommits} {
		v := tx.Bucket([]byte("meta")).Get([]byte(key))
		if v != nil && len(v) != 8 {
			return invalid()
		}
	}
	if number(tx, "handoff") > 1 {
		return invalid()
	}
	var active uint64
	if err := tx.Bucket([]byte(commitBucket)).ForEach(func(k, v []byte) error {
		var entry commitEntry
		if err := decode(v, &entry); err != nil {
			return err
		}
		p := entry.Permit
		if string(k) != p.ID || !validKey(p.ID) || p.Deployment != string(tx.Bucket([]byte("meta")).Get([]byte("deployment"))) || p.Fence != number(tx, "fence") || p.Epoch != number(tx, commitEpoch) || !validKey(p.Participant) || !validKey(p.AssignmentID) || p.AssignmentVersion == 0 {
			return invalid()
		}
		if !entry.Finished {
			active++
		}
		return nil
	}); err != nil {
		return err
	}
	if active != number(tx, activeCommits) {
		return invalid()
	}
	sequence := number(tx, "sequence")
	var pending uint64
	if err := tx.Bucket([]byte("records")).ForEach(func(k, v []byte) error {
		if len(k) != 8 {
			return invalid()
		}
		var r Record
		if err := decode(v, &r); err != nil {
			return err
		}
		if r.Receipt.Sequence != binary.BigEndian.Uint64(k) || r.Receipt.Sequence > sequence ||
			len(r.Receipt.ID) != 48 || !validKey(r.Owner) || !validKey(r.Kind) || !validKey(r.Identity) ||
			r.AcceptedAt.IsZero() || r.UpdatedAt.IsZero() {
			return invalid()
		}
		switch r.Outcome.Status {
		case Pending, Retryable:
			pending++
		case Committed, Terminal:
		default:
			return invalid()
		}
		var id identity
		if err := decode(tx.Bucket([]byte("identities")).Get(idKey(r.AppendRequest)), &id); err != nil {
			return err
		}
		if id.Expired || id.Receipt != r.Receipt || (!r.Redacted && id.Hash != payloadHash(r.Payload)) || (r.Redacted && (len(r.Payload) != 0 || !r.Outcome.Resolved())) {
			return invalid()
		}
		back := tx.Bucket([]byte("receipts")).Get([]byte(r.Receipt.ID))
		if len(back) != 8 || binary.BigEndian.Uint64(back) != r.Receipt.Sequence {
			return invalid()
		}
		return nil
	}); err != nil {
		return err
	}
	if pending != number(tx, "pending") {
		return invalid()
	}
	if err := tx.Bucket([]byte("identities")).ForEach(func(k, v []byte) error {
		var id identity
		if err := decode(v, &id); err != nil {
			return err
		}
		if len(k) != 32 || len(id.Hash) != 64 || len(id.Receipt.ID) != 48 || id.Receipt.Sequence == 0 || id.Receipt.Sequence > sequence {
			return invalid()
		}
		if !id.Expired && tx.Bucket([]byte("records")).Get(seqKey(id.Receipt.Sequence)) == nil {
			return invalid()
		}
		return nil
	}); err != nil {
		return err
	}
	if err := tx.Bucket([]byte("receipts")).ForEach(func(k, v []byte) error {
		if len(k) != 48 || len(v) != 8 || tx.Bucket([]byte("records")).Get(v) == nil {
			return invalid()
		}
		return nil
	}); err != nil {
		return err
	}
	if err := tx.Bucket([]byte("state")).ForEach(func(k, v []byte) error {
		var parts []string
		if err := json.Unmarshal(k, &parts); err != nil || len(parts) != 2 {
			return invalid()
		}
		var state State
		if err := decode(v, &state); err != nil {
			return err
		}
		if state.Version == 0 {
			return invalid()
		}
		return nil
	}); err != nil {
		return err
	}
	for _, name := range []string{"cutoffs", "fences"} {
		if err := tx.Bucket([]byte(name)).ForEach(func(_, v []byte) error {
			if len(v) != 8 {
				return invalid()
			}
			bound := sequence
			if name == "fences" {
				bound = number(tx, "fence")
			}
			if binary.BigEndian.Uint64(v) > bound {
				return invalid()
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
