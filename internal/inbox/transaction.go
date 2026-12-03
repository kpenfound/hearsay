package inbox

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	bolt "go.etcd.io/bbolt"
)

type unresolved struct {
	sequence  uint64
	accepted  time.Time
	retryable bool
}

type accounting struct {
	bytes   int64
	pending []unresolved
}

func (a *accounting) find(sequence uint64) (int, bool) {
	return slices.BinarySearchFunc(a.pending, sequence, func(u unresolved, sequence uint64) int { return cmp.Compare(u.sequence, sequence) })
}

func (a *accounting) track(r Record) {
	index, found := a.find(r.Receipt.Sequence)
	switch {
	case r.Outcome.Resolved() && found:
		a.pending = slices.Delete(a.pending, index, index+1)
	case !r.Outcome.Resolved() && found:
		a.pending[index].retryable = r.Outcome.Status == Retryable
	case !r.Outcome.Resolved():
		a.pending = slices.Insert(a.pending, index, unresolved{sequence: r.Receipt.Sequence, accepted: r.AcceptedAt, retryable: r.Outcome.Status == Retryable})
	}
}

type transaction struct {
	*bolt.Tx
	bytes   int64
	changed []Record
}

func (t *transaction) commit(a *accounting) {
	a.bytes += t.bytes
	for _, r := range t.changed {
		a.track(r)
	}
}

func (t *transaction) put(bucket string, key, value []byte) error {
	b := t.Bucket([]byte(bucket))
	if err := t.replace(bucket, key, b.Get(key), value); err != nil {
		return err
	}
	return b.Put(key, value)
}

func (t *transaction) clear(bucket string) error {
	if err := t.Bucket([]byte(bucket)).ForEach(func(k, v []byte) error { return t.replace(bucket, k, v, nil) }); err != nil {
		return err
	}
	if err := t.DeleteBucket([]byte(bucket)); err != nil {
		return err
	}
	_, err := t.CreateBucket([]byte(bucket))
	return err
}

func (t *transaction) putJSON(bucket string, key []byte, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encoding inbox value: %w", err)
	}
	return t.put(bucket, key, data)
}

func (t *transaction) putRecord(r Record) error {
	if err := t.putJSON("records", seqKey(r.Receipt.Sequence), r); err != nil {
		return err
	}
	t.changed = append(t.changed, Record{Receipt: r.Receipt, AcceptedAt: r.AcceptedAt, Outcome: r.Outcome})
	return nil
}

func (t *transaction) setNumber(key string, n uint64) error {
	return t.put("meta", []byte(key), seqKey(n))
}

func (t *transaction) replace(bucket string, key, before, after []byte) error {
	for _, side := range []struct {
		value []byte
		sign  int64
	}{{before, -1}, {after, 1}} {
		if side.value == nil {
			continue
		}
		n, err := charge(bucket, key, side.value)
		if err != nil {
			return err
		}
		t.bytes += side.sign * n
	}
	return nil
}

func charge(bucket string, key, value []byte) (int64, error) {
	if bucket != "records" {
		return int64(len(key) + len(value) + 64), nil
	}
	var r Record
	if err := decode(value, &r); err != nil {
		return 0, err
	}
	r.Outcome, r.UpdatedAt = Outcome{}, time.Time{}
	base, err := json.Marshal(r)
	if err != nil {
		return 0, fmt.Errorf("measuring inbox record: %w", err)
	}
	return int64(len(key) + len(base) + 64 + recordReserve), nil
}

func measure(tx *bolt.Tx) (accounting, error) {
	var a accounting
	for _, name := range buckets {
		if err := tx.Bucket([]byte(name)).ForEach(func(k, v []byte) error {
			n, err := charge(name, k, v)
			a.bytes += n
			if err != nil || name != "records" {
				return err
			}
			var r Record
			if err := decode(v, &r); err != nil {
				return err
			}
			a.track(r)
			return nil
		}); err != nil {
			return accounting{}, err
		}
	}
	return a, nil
}

func number(tx *bolt.Tx, key string) uint64 {
	v := tx.Bucket([]byte("meta")).Get([]byte(key))
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}
