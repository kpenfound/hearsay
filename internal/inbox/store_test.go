package inbox_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

func options(dir string) inbox.Options {
	return inbox.Options{Directory: dir, Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 20,
		MaxPending: 10, MaxPayload: 1 << 16, OutcomeRetention: time.Hour}
}

func request(id string) inbox.AppendRequest {
	return inbox.AppendRequest{Kind: "event", Identity: id, Owner: "caller", Payload: []byte("event")}
}

func TestAcceptanceRefusalsAreAtomic(t *testing.T) {
	for _, name := range []string{"pending capacity", "byte capacity", "identity conflict", "checkpoint conflict", "canceled request", "superseded fence"} {
		t.Run(name, func(t *testing.T) {
			opts := options(t.TempDir())
			if name == "pending capacity" {
				opts.MaxPending = 1
			}
			if name == "byte capacity" {
				opts.MaxBytes = 8192
			}
			s, err := inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			first, err := s.Append(t.Context(), request("one"))
			if err != nil {
				t.Fatal(err)
			}
			batch := inbox.Batch{Appends: []inbox.AppendRequest{request("two")}, Changes: []inbox.Change{{Namespace: "cursor", Key: "source", Data: []byte("next")}}}
			ctx := t.Context()
			want := inbox.ErrCapacity
			switch name {
			case "identity conflict":
				batch.Appends = append(batch.Appends, request("one"))
				batch.Appends[1].Payload = []byte("conflicting event")
				want = inbox.ErrConflict
			case "checkpoint conflict":
				batch.Changes[0].Expected = 4
				want = inbox.ErrConflict
			case "canceled request":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
				want = context.Canceled
			case "superseded fence":
				old, e := s.AcquireFence(t.Context(), "old")
				if e != nil {
					t.Fatal(e)
				}
				current, e := s.AcquireFence(t.Context(), "new")
				if e != nil || current <= old {
					t.Fatalf("new fence = %d, %v", current, e)
				}
				if _, e = s.AcquireFence(t.Context(), "old"); !errors.Is(e, inbox.ErrFenced) {
					t.Fatalf("old reacquisition = %v", e)
				}
				batch.Fence = old
				want = inbox.ErrFenced
			}
			result, err := s.Accept(ctx, batch)
			if !errors.Is(err, want) || len(result.Receipts) != 0 || len(result.Versions) != 0 {
				t.Fatalf("refusal = %+v, %v, want %v", result, err, want)
			}
			state, err := s.LoadState(t.Context(), "cursor", "source")
			if err != nil || state.Version != 0 {
				t.Fatalf("checkpoint advanced after refusal: %+v, %v", state, err)
			}
			stats, err := s.Stats(t.Context())
			if err != nil || stats.Sequence != first.Sequence || stats.Pending != 1 {
				t.Fatalf("partial acceptance: %+v, %v", stats, err)
			}
			retry, err := s.Append(t.Context(), request("one"))
			if err != nil || retry != first {
				t.Fatalf("retry at capacity = %+v, %v", retry, err)
			}
		})
	}
}

func TestStorageOpenRefusals(t *testing.T) {
	for _, name := range []string{"missing directory", "not directory", "symlink directory", "unsafe permissions", "read-only directory", "read-only file", "empty file", "symlink file", "corrupt file", "deployment mismatch", "config mismatch", "second writer"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opts := options(dir)
			switch name {
			case "missing directory":
				opts.Directory = filepath.Join(dir, "missing")
			case "not directory":
				p := filepath.Join(dir, "file")
				if err := os.WriteFile(p, []byte("file"), 0600); err != nil {
					t.Fatal(err)
				}
				opts.Directory = p
			case "symlink directory":
				p := filepath.Join(dir, "link")
				if err := os.Symlink(t.TempDir(), p); err != nil {
					t.Fatal(err)
				}
				opts.Directory = p
			case "unsafe permissions":
				if err := os.Chmod(dir, 0777); err != nil {
					t.Fatal(err)
				}
			case "read-only directory":
				if err := os.Chmod(dir, 0500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
			case "read-only file", "empty file", "symlink file":
				s, err := inbox.Open(t.Context(), opts)
				if err != nil {
					t.Fatal(err)
				}
				if err = s.Close(); err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(dir, "inbox.db")
				switch name {
				case "read-only file":
					err = os.Chmod(path, 0400)
				case "empty file":
					err = os.Truncate(path, 0)
				case "symlink file":
					err = os.Rename(path, path+".target")
					if err == nil {
						err = os.Symlink(path+".target", path)
					}
				}
				if err != nil {
					t.Fatal(err)
				}
			case "corrupt file":
				if err := os.WriteFile(filepath.Join(dir, "inbox.db"), make([]byte, 32768), 0600); err != nil {
					t.Fatal(err)
				}
			default:
				s, err := inbox.Open(t.Context(), opts)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.Append(t.Context(), request("one")); err != nil {
					t.Fatal(err)
				}
				if name == "second writer" {
					defer s.Close()
				} else if err = s.Close(); err != nil {
					t.Fatal(err)
				}
				if name == "deployment mismatch" {
					opts.Deployment = "other"
				}
				if name == "config mismatch" {
					opts.ConfigDigest = "other"
				}
			}
			s, err := inbox.Open(t.Context(), opts)
			if err == nil {
				s.Close()
				t.Fatal("unsafe storage was accepted")
			}
		})
	}
}

func TestConditionalResyncAndReplayOutcomes(t *testing.T) {
	s, err := inbox.Open(t.Context(), options(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, tc := range []struct {
		name     string
		expected uint64
		data     string
		want     error
	}{
		{"owe", 0, "generation-one", nil},
		{"new request", 1, "generation-two", nil},
		{"stale completion", 1, "settled", inbox.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.Accept(t.Context(), inbox.Batch{Changes: []inbox.Change{{Namespace: "resync", Key: "source/container", Expected: tc.expected, Data: []byte(tc.data)}}})
			if !errors.Is(err, tc.want) {
				t.Fatalf("conditional resync = %v, want %v", err, tc.want)
			}
		})
	}
	state, err := s.LoadState(t.Context(), "resync", "source/container")
	if err != nil || state.Version != 2 || string(state.Data) != "generation-two" {
		t.Fatalf("new obligation lost: %+v, %v", state, err)
	}
	r, err := s.Append(t.Context(), request("one"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		outcome inbox.Outcome
		want    error
	}{
		{"retryable remains unresolved", inbox.Outcome{Status: inbox.Retryable, Code: "retry"}, nil},
		{"confirmed commit", inbox.Outcome{Status: inbox.Committed, Reference: "event"}, nil},
		{"idempotent confirmation", inbox.Outcome{Status: inbox.Committed, Reference: "event"}, nil},
		{"resolved record cannot regress", inbox.Outcome{Status: inbox.Retryable}, inbox.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: r.ID, Outcome: tc.outcome}); !errors.Is(err, tc.want) {
				t.Fatalf("outcome = %v, want %v", err, tc.want)
			}
			page, err := s.PendingThrough(t.Context(), r.Sequence, 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			if tc.outcome.Status == inbox.Retryable && tc.want == nil && len(page) != 1 {
				t.Fatal("retryable failure opened replay barrier")
			}
		})
	}
}

func TestOutcomesFitAtCapacity(t *testing.T) {
	for _, status := range []inbox.Status{inbox.Retryable, inbox.Committed, inbox.Terminal} {
		t.Run(string(status), func(t *testing.T) {
			opts := options(t.TempDir())
			s, err := inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			receipt, err := s.Append(t.Context(), request("one"))
			if err != nil {
				s.Close()
				t.Fatal(err)
			}
			before, err := s.Stats(t.Context())
			if err != nil {
				s.Close()
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			opts.MaxBytes = before.Bytes
			s, err = inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.Append(t.Context(), request("two")); !errors.Is(err, inbox.ErrCapacity) {
				t.Fatalf("full inbox accepted new work: %v", err)
			}
			outcome := inbox.Outcome{Status: status, Code: strings.Repeat("<", 128), Reference: strings.Repeat("<", 512)}
			if err := s.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: outcome}); err != nil {
				t.Fatalf("reserved outcome space unavailable: %v", err)
			}
			record, err := s.LookupReceipt(t.Context(), "caller", receipt.ID)
			if err != nil || record.Outcome != outcome {
				t.Fatalf("outcome at capacity = %+v, %v", record, err)
			}
			after, err := s.Stats(t.Context())
			if err != nil || after.Bytes != before.Bytes {
				t.Fatalf("mutable outcome consumed acceptance capacity: before=%+v, after=%+v, err=%v", before, after, err)
			}
			if outcome.Resolved() && after.Pending != 0 {
				t.Fatal("confirmed work stayed pending at capacity")
			}
		})
	}
}
