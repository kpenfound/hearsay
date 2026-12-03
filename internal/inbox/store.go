package inbox

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

const (
	schema        = "hearsay-inbox-1"
	recordReserve = 4096
	pageBytes     = 8 << 20
)

var buckets = []string{"meta", "records", "identities", "receipts", "state", "cutoffs", "fences"}

// Options bounds retained data. Directory must already exist on retained storage.
type Options struct {
	Directory        string
	Deployment       string
	ConfigDigest     string
	MaxBytes         int64
	MaxPending       int
	MaxPayload       int
	OutcomeRetention time.Duration
}

// Store owns an exclusively locked bbolt file. Close waits for all active operations.
type Store struct {
	mu      sync.RWMutex
	handoff chan struct{}
	barrier CommitBarrier
	db      *bolt.DB
	opts    Options
	failed  error
	changed chan struct{}
}

type identity struct {
	Receipt Receipt `json:"receipt"`
	Hash    string  `json:"hash"`
	Expired bool    `json:"expired,omitempty"`
}

// Open validates retained state and obtains the sole writer lock. Commits always fsync.
func Open(ctx context.Context, opts Options) (_ *Store, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(opts.Directory) || opts.Deployment == "" || opts.ConfigDigest == "" ||
		opts.MaxBytes < 4096 || opts.MaxPending < 1 || opts.MaxPayload < 1 ||
		opts.MaxPayload > pageBytes/2 || opts.OutcomeRetention <= 0 {
		return nil, fmt.Errorf("opening inbox: %w", ErrInvalid)
	}
	info, err := os.Lstat(opts.Directory)
	if err != nil {
		return nil, storage("reading data directory", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0022 != 0 || info.Mode().Perm()&0700 != 0700 {
		return nil, fmt.Errorf("data directory must be an existing absolute directory with owner read/write/search and without group or world write permission: %w", ErrInvalid)
	}
	path := filepath.Join(opts.Directory, "inbox.db")
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() == 0 {
			return nil, fmt.Errorf("unsafe or empty inbox file: %w", ErrStorage)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, storage("reading inbox file", err)
	}
	var opened *bolt.DB
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("opening corrupt inbox: %w", ErrStorage)
		}
		if err != nil && opened != nil {
			err = errors.Join(err, opened.Close())
		}
	}()
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, storage("opening inbox (one writer required)", err)
	}
	opened = db
	s := &Store{db: db, opts: opts, changed: make(chan struct{}), handoff: make(chan struct{}, 1)}
	if err = db.View(func(tx *bolt.Tx) error {
		var found error
		for e := range tx.Check() {
			found = errors.Join(found, e)
		}
		return found
	}); err != nil {
		return nil, storage("checking inbox integrity", err)
	}
	if err = db.Update(func(tx *bolt.Tx) error {
		if m := tx.Bucket([]byte("meta")); m != nil {
			if string(m.Get([]byte("schema"))) != schema ||
				string(m.Get([]byte("deployment"))) != opts.Deployment ||
				string(m.Get([]byte("digest"))) != opts.ConfigDigest {
				return fmt.Errorf("inbox schema, deployment or configuration mismatch: %w", ErrConflict)
			}
			for _, name := range buckets {
				if tx.Bucket([]byte(name)) == nil {
					return fmt.Errorf("missing inbox bucket: %w", ErrStorage)
				}
			}
			return validate(tx)
		}
		for _, name := range buckets {
			if _, e := tx.CreateBucket([]byte(name)); e != nil {
				return e
			}
		}
		m := tx.Bucket([]byte("meta"))
		for k, v := range map[string]string{"schema": schema, "deployment": opts.Deployment, "digest": opts.ConfigDigest} {
			if e := m.Put([]byte(k), []byte(v)); e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		return nil, storage("initializing inbox", err)
	}
	dir, err := os.Open(opts.Directory)
	if err != nil {
		return nil, storage("opening directory for sync", err)
	}
	err = errors.Join(dir.Sync(), dir.Close())
	if err != nil {
		return nil, storage("syncing inbox directory", err)
	}
	return s, nil
}

// Close waits for in-flight transactions and releases exclusive ownership.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	close(s.changed)
	if err != nil {
		return storage("closing inbox", err)
	}
	return nil
}

func storage(action string, err error) error {
	return fmt.Errorf("%s: %w: %w", action, ErrStorage, err)
}

func (s *Store) read(ctx context.Context, fn func(*bolt.Tx) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.db == nil {
		return storage("reading closed inbox", bolterrors.ErrDatabaseNotOpen)
	}
	if s.failed != nil {
		return s.failed
	}
	err := s.db.View(fn)
	if err != nil {
		return fmt.Errorf("reading inbox: %w", err)
	}
	return nil
}

func (s *Store) write(ctx context.Context, fence uint64, fn func(*bolt.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.db == nil {
		return storage("writing closed inbox", bolterrors.ErrDatabaseNotOpen)
	}
	if s.failed != nil {
		return s.failed
	}
	err := s.db.Update(func(tx *bolt.Tx) error {
		if fence != 0 && (number(tx, "fence") != fence || number(tx, "handoff") != 0) {
			return ErrFenced
		}
		before, err := usage(tx)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			return err
		}
		after, err := usage(tx)
		if err != nil {
			return err
		}
		if after > s.opts.MaxBytes && after > before {
			return ErrCapacity
		}
		return ctx.Err()
	})
	if err != nil {
		if errors.Is(err, ErrCapacity) || errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) ||
			errors.Is(err, ErrRecovery) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrExpired) || errors.Is(err, ErrFenced) ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("committing inbox: %w", err)
		}
		s.failed = storage("committing inbox; restart and inspect storage before retrying", err)
		close(s.changed)
		s.changed = make(chan struct{})
		return s.failed
	}
	close(s.changed)
	s.changed = make(chan struct{})
	return nil
}

func number(tx *bolt.Tx, key string) uint64 {
	v := tx.Bucket([]byte("meta")).Get([]byte(key))
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

func seqKey(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }

func setNumber(tx *bolt.Tx, key string, n uint64) error {
	return tx.Bucket([]byte("meta")).Put([]byte(key), seqKey(n))
}

func usage(tx *bolt.Tx) (int64, error) {
	var total int64
	for _, name := range buckets {
		b := tx.Bucket([]byte(name))
		if err := b.ForEach(func(k, v []byte) error {
			n := len(k) + len(v) + 64
			if name == "records" {
				var r Record
				if err := decode(v, &r); err != nil {
					return err
				}
				r.Outcome, r.UpdatedAt = Outcome{}, time.Time{}
				base, err := json.Marshal(r)
				if err != nil {
					return fmt.Errorf("measuring inbox record: %w", err)
				}
				n = len(k) + len(base) + 64 + recordReserve
			}
			total += int64(n)
			return nil
		}); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func putJSON(b *bolt.Bucket, key []byte, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encoding inbox value: %w", err)
	}
	return b.Put(key, data)
}

func decode(data []byte, value any) error {
	if err := json.Unmarshal(data, value); err != nil {
		return storage("decoding inbox value", err)
	}
	return nil
}

func joined(parts ...string) []byte {
	b, _ := json.Marshal(parts)
	return b
}

func idKey(a AppendRequest) []byte {
	sum := sha256.Sum256(joined(a.Owner, a.Kind, a.Identity))
	return sum[:]
}

func payloadHash(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func validKey(v string) bool { return len(v) > 0 && len(v) <= 512 }

// Append returns the original receipt for identical retries and refuses identity reuse with a different payload.
func (s *Store) Append(ctx context.Context, a AppendRequest) (Receipt, error) {
	r, err := s.Accept(ctx, Batch{Appends: []AppendRequest{a}})
	if err != nil {
		return Receipt{}, err
	}
	return r.Receipts[0], nil
}

// Accept atomically commits records and compare-and-swap checkpoint changes.
func (s *Store) Accept(ctx context.Context, batch Batch) (BatchResult, error) {
	var out BatchResult
	apply := func(tx *bolt.Tx) error {
		var err error
		out, err = s.accept(tx, batch)
		return err
	}
	var err error
	if slices.ContainsFunc(batch.Changes, func(c Change) bool { return c.Namespace == AssignmentNamespace && !c.CheckOnly }) {
		err = s.transition(ctx, func(tx *bolt.Tx) (bool, error) {
			if batch.Fence != 0 && number(tx, "fence") != batch.Fence {
				return false, ErrFenced
			}
			for _, c := range batch.Changes {
				var current State
				if v := tx.Bucket([]byte("state")).Get(joined(c.Namespace, c.Key)); v != nil {
					if err := decode(v, &current); err != nil {
						return false, err
					}
				}
				if current.Version != c.Expected {
					return false, ErrConflict
				}
			}
			return true, nil
		}, apply)
	} else {
		err = s.write(ctx, batch.Fence, apply)
	}
	if err != nil {
		return BatchResult{}, err
	}
	return out, nil
}

func (s *Store) accept(tx *bolt.Tx, batch Batch) (BatchResult, error) {
	out := BatchResult{Receipts: []Receipt{}, Versions: []uint64{}}
	if len(batch.Appends)+len(batch.Changes) == 0 || len(batch.Appends) > 128 || len(batch.Changes) > 128 {
		return out, ErrInvalid
	}
	for _, a := range batch.Appends {
		r, err := s.append(tx, a)
		if err != nil {
			return out, err
		}
		out.Receipts = append(out.Receipts, r)
	}
	for _, c := range batch.Changes {
		if !validKey(c.Namespace) || !validKey(c.Key) || len(c.Data) > s.opts.MaxPayload {
			return out, ErrInvalid
		}
		b := tx.Bucket([]byte("state"))
		key := joined(c.Namespace, c.Key)
		var current State
		if v := b.Get(key); v != nil {
			if err := decode(v, &current); err != nil {
				return out, err
			}
		}
		if current.Version != c.Expected {
			return out, ErrConflict
		}
		if c.CheckOnly {
			if len(c.Data) != 0 {
				return out, ErrInvalid
			}
			out.Versions = append(out.Versions, current.Version)
			continue
		}
		if current.Version == ^uint64(0) {
			return out, ErrCapacity
		}
		current = State{Version: current.Version + 1, Data: c.Data}
		if err := putJSON(b, key, current); err != nil {
			return out, err
		}
		out.Versions = append(out.Versions, current.Version)
	}
	return out, nil
}

func (s *Store) append(tx *bolt.Tx, a AppendRequest) (Receipt, error) {
	if !validKey(a.Kind) || !validKey(a.Owner) || !validKey(a.Identity) || len(a.Payload) > s.opts.MaxPayload {
		return Receipt{}, ErrInvalid
	}
	identities := tx.Bucket([]byte("identities"))
	key, hash := idKey(a), payloadHash(a.Payload)
	if v := identities.Get(key); v != nil {
		var existing identity
		if err := decode(v, &existing); err != nil {
			return Receipt{}, err
		}
		if existing.Hash != hash {
			return Receipt{}, ErrConflict
		}
		if existing.Expired {
			return Receipt{}, ErrExpired
		}
		return existing.Receipt, nil
	}
	if number(tx, "pending") >= uint64(s.opts.MaxPending) || number(tx, "sequence") == ^uint64(0) {
		return Receipt{}, ErrCapacity
	}
	var random [24]byte
	if _, err := rand.Read(random[:]); err != nil {
		return Receipt{}, err
	}
	r := Receipt{ID: hex.EncodeToString(random[:]), Sequence: number(tx, "sequence") + 1}
	now := time.Now().UTC()
	record := Record{Receipt: r, AppendRequest: a, AcceptedAt: now, UpdatedAt: now, Outcome: Outcome{Status: Pending}}
	if err := putJSON(tx.Bucket([]byte("records")), seqKey(r.Sequence), record); err != nil {
		return Receipt{}, err
	}
	if err := putJSON(identities, key, identity{Receipt: r, Hash: hash}); err != nil {
		return Receipt{}, err
	}
	if err := tx.Bucket([]byte("receipts")).Put([]byte(r.ID), seqKey(r.Sequence)); err != nil {
		return Receipt{}, err
	}
	if err := setNumber(tx, "sequence", r.Sequence); err != nil {
		return Receipt{}, err
	}
	return r, setNumber(tx, "pending", number(tx, "pending")+1)
}

// CaptureCutoff persists a fixed sequence for an idempotent window identity.
func (s *Store) CaptureCutoff(ctx context.Context, window string) (uint64, error) {
	if !validKey(window) {
		return 0, ErrInvalid
	}
	var cutoff uint64
	err := s.write(ctx, 0, func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("cutoffs"))
		if v := b.Get([]byte(window)); v != nil {
			cutoff = binary.BigEndian.Uint64(v)
			return nil
		}
		cutoff = number(tx, "sequence")
		return b.Put([]byte(window), seqKey(cutoff))
	})
	if err != nil {
		return 0, err
	}
	return cutoff, nil
}

// PendingThrough returns unresolved records in sequence order, bounded by count and encoded bytes.
func (s *Store) PendingThrough(ctx context.Context, cutoff, after uint64, limit int) ([]Record, error) {
	if limit < 1 || limit > 128 {
		return nil, ErrInvalid
	}
	out := []Record{}
	err := s.read(ctx, func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("records")).Cursor()
		size := 0
		for k, v := c.Seek(seqKey(after)); k != nil; k, v = c.Next() {
			seq := binary.BigEndian.Uint64(k)
			if seq > cutoff {
				break
			}
			if seq <= after {
				continue
			}
			var r Record
			if err := decode(v, &r); err != nil {
				return err
			}
			if r.Outcome.Resolved() {
				continue
			}
			if len(out) > 0 && size+len(v) > pageBytes {
				break
			}
			size += len(v)
			out = append(out, r)
			if len(out) == limit {
				break
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// LookupReceipt returns the same not-found result for expired, unknown and foreign receipts.
func (s *Store) LookupReceipt(ctx context.Context, owner, receipt string) (Record, error) {
	var out Record
	err := s.read(ctx, func(tx *bolt.Tx) error {
		key := tx.Bucket([]byte("receipts")).Get([]byte(receipt))
		if key == nil {
			return ErrNotFound
		}
		if err := decode(tx.Bucket([]byte("records")).Get(key), &out); err != nil {
			return err
		}
		if out.Owner != owner {
			return ErrNotFound
		}
		return nil
	})
	if err != nil {
		return Record{}, err
	}
	return out, nil
}

// RecordOutcome retains failures for replay and makes resolved outcomes immutable.
func (s *Store) RecordOutcome(ctx context.Context, req OutcomeRequest) error {
	o := req.Outcome
	if (o.Status != Retryable && o.Status != Committed && o.Status != Terminal) || len(o.Code) > 128 || len(o.Reference) > 2048 {
		return ErrInvalid
	}
	encoded, err := json.Marshal(o)
	if err != nil {
		return fmt.Errorf("encoding replay outcome: %w", err)
	}
	if len(encoded) > recordReserve {
		return ErrInvalid
	}
	return s.write(ctx, req.Fence, func(tx *bolt.Tx) error {
		key := tx.Bucket([]byte("receipts")).Get([]byte(req.Receipt))
		if key == nil {
			return ErrNotFound
		}
		b := tx.Bucket([]byte("records"))
		var r Record
		if err := decode(b.Get(key), &r); err != nil {
			return err
		}
		if r.Outcome == o {
			return nil
		}
		if r.Outcome.Resolved() {
			return ErrConflict
		}
		if o.Resolved() {
			if err := setNumber(tx, "pending", number(tx, "pending")-1); err != nil {
				return err
			}
		}
		r.Outcome, r.UpdatedAt = o, time.Now().UTC()
		if o.Status == Terminal && o.Code == "deleted" {
			r.Payload, r.Redacted = nil, true
		}
		return putJSON(b, key, r)
	})
}

// LoadState returns an absent value at version zero, suitable for conditional creation.
func (s *Store) LoadState(ctx context.Context, namespace, key string) (State, error) {
	if !validKey(namespace) || !validKey(key) {
		return State{}, ErrInvalid
	}
	var out State
	err := s.read(ctx, func(tx *bolt.Tx) error {
		v := tx.Bucket([]byte("state")).Get(joined(namespace, key))
		if v == nil {
			return nil
		}
		return decode(v, &out)
	})
	return out, err
}

// AcquireFence issues a monotonic ownership token once per acquisition identity.
// A superseded identity cannot reacquire ownership by retrying.
func (s *Store) AcquireFence(ctx context.Context, acquisition string) (uint64, error) {
	if !validKey(acquisition) {
		return 0, ErrInvalid
	}
	var token uint64
	err := s.transition(ctx, func(tx *bolt.Tx) (bool, error) {
		v := tx.Bucket([]byte("fences")).Get([]byte(acquisition))
		if v != nil {
			token = binary.BigEndian.Uint64(v)
			if token != number(tx, "fence") {
				return false, ErrFenced
			}
			return false, nil
		}
		return true, nil
	}, func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("fences"))
		if v := b.Get([]byte(acquisition)); v != nil {
			token = binary.BigEndian.Uint64(v)
			if token != number(tx, "fence") {
				return ErrFenced
			}
			return nil
		}
		token = number(tx, "fence") + 1
		if token == 0 {
			return ErrCapacity
		}
		if err := setNumber(tx, "fence", token); err != nil {
			return err
		}
		return b.Put([]byte(acquisition), seqKey(token))
	})
	if err != nil {
		return 0, err
	}
	return token, nil
}

// Prune removes only resolved records older than the retention deadline.
// Minimal identity hashes stay charged to capacity so an expired retry cannot enqueue again.
func (s *Store) Prune(ctx context.Context, now time.Time) (int, error) {
	n := 0
	err := s.write(ctx, 0, func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("records"))
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			var r Record
			if err := decode(v, &r); err != nil {
				return err
			}
			if !r.Outcome.Resolved() || now.Sub(r.UpdatedAt) < s.opts.OutcomeRetention {
				continue
			}
			ids := tx.Bucket([]byte("identities"))
			var id identity
			key := idKey(r.AppendRequest)
			if err := decode(ids.Get(key), &id); err != nil {
				return err
			}
			id.Expired = true
			if err := putJSON(ids, key, id); err != nil {
				return err
			}
			if err := tx.Bucket([]byte("receipts")).Delete([]byte(r.Receipt.ID)); err != nil {
				return err
			}
			if err := c.Delete(); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Stats reads local backlog, oldest unresolved acceptance, and retained logical bytes.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	var out Stats
	err := s.read(ctx, func(tx *bolt.Tx) error {
		out.Handoff = number(tx, "handoff") != 0
		ledger, err := loadCommits(tx)
		if err != nil {
			return err
		}
		out.Reservations = ledger.active()
		out.Sequence, out.Pending, out.Fence = number(tx, "sequence"), int(number(tx, "pending")), number(tx, "fence")
		out.Bytes, err = usage(tx)
		if err != nil {
			return err
		}
		return tx.Bucket([]byte("records")).ForEach(func(_, v []byte) error {
			var r Record
			if err := decode(v, &r); err != nil {
				return err
			}
			if r.Outcome.Resolved() {
				return nil
			}
			if r.Outcome.Status == Retryable {
				out.Retryable++
			}
			if out.Oldest.IsZero() || r.AcceptedAt.Before(out.Oldest) {
				out.Oldest = r.AcceptedAt
			}
			return nil
		})
	})
	return out, err
}

// WaitState waits for a later committed version without timers or Postgres.
func (s *Store) WaitState(ctx context.Context, namespace, key string, after uint64) (State, error) {
	for {
		s.mu.RLock()
		changed := s.changed
		s.mu.RUnlock()
		current, err := s.LoadState(ctx, namespace, key)
		if err != nil || current.Version > after {
			return current, err
		}
		select {
		case <-ctx.Done():
			return State{}, ctx.Err()
		case <-changed:
		}
	}
}

var _ Backend = (*Store)(nil)
