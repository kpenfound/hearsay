package inbox_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

func roomy(t *testing.T) inbox.Options {
	t.Helper()
	opts := options(t.TempDir())
	opts.MaxBytes, opts.MaxPending = 1<<30, 10000
	return opts
}

func fill(t *testing.T, s *inbox.Store, from, to int) []inbox.Receipt {
	t.Helper()
	var out []inbox.Receipt
	for start := from; start < to; start += 128 {
		var batch inbox.Batch
		for i := start; i < min(to, start+128); i++ {
			batch.Appends = append(batch.Appends, request(fmt.Sprintf("record-%d", i)))
		}
		result, err := s.Accept(t.Context(), batch)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, result.Receipts...)
	}
	return out
}

func TestRetainedAccountingMatchesReopenedStorage(t *testing.T) {
	ctx := t.Context()
	settle := func(t *testing.T, s *inbox.Store, r inbox.Receipt, o inbox.Outcome) {
		t.Helper()
		if err := s.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: r.ID, Outcome: o}); err != nil {
			t.Fatal(err)
		}
	}
	committed := inbox.Outcome{Status: inbox.Committed, Code: "stored"}
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, s *inbox.Store, receipts []inbox.Receipt)
		want   int
	}{
		{"accepted only", func(*testing.T, *inbox.Store, []inbox.Receipt) {}, 6},
		{"retried and resolved out of order", func(t *testing.T, s *inbox.Store, receipts []inbox.Receipt) {
			settle(t, s, receipts[2], inbox.Outcome{Status: inbox.Retryable, Code: "failed"})
			settle(t, s, receipts[0], committed)
			settle(t, s, receipts[4], inbox.Outcome{Status: inbox.Terminal, Code: "deleted"})
		}, 4},
		{"resolved after retry", func(t *testing.T, s *inbox.Store, receipts []inbox.Receipt) {
			settle(t, s, receipts[1], inbox.Outcome{Status: inbox.Retryable, Code: "failed"})
			settle(t, s, receipts[1], committed)
		}, 5},
		{"refused batch", func(t *testing.T, s *inbox.Store, _ []inbox.Receipt) {
			batch := inbox.Batch{Appends: []inbox.AppendRequest{request("refused")}, Changes: []inbox.Change{{Namespace: "cursor", Key: "source", Expected: 9, Data: []byte("x")}}}
			if _, err := s.Accept(ctx, batch); err == nil {
				t.Fatal("a conflicting batch was accepted")
			}
		}, 6},
		{"checkpoints, cutoffs and ownership", func(t *testing.T, s *inbox.Store, _ []inbox.Receipt) {
			for version, data := range []string{"a longer checkpoint", "short"} {
				if _, err := s.Accept(ctx, inbox.Batch{Changes: []inbox.Change{{Namespace: "cursor", Key: "source", Expected: uint64(version), Data: []byte(data)}}}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.CaptureCutoff(ctx, "window"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.AcquireFence(ctx, "owner"); err != nil {
				t.Fatal(err)
			}
		}, 6},
		{"pruned and compacted", func(t *testing.T, s *inbox.Store, receipts []inbox.Receipt) {
			settle(t, s, receipts[0], committed)
			if n, err := s.Prune(ctx, time.Now().Add(2*time.Hour)); err != nil || n != 1 {
				t.Fatalf("pruned %d, %v", n, err)
			}
			settle(t, s, receipts[3], committed)
			if _, err := s.Compact(ctx, inbox.Batch{Changes: []inbox.Change{{Namespace: "proof", Key: "absent", CheckOnly: true}}}, receipts[5].Sequence); err != nil {
				t.Fatal(err)
			}
		}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := roomy(t)
			s, err := inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			receipts := fill(t, s, 0, 6)
			tc.change(t, s, receipts)
			before, err := s.Stats(ctx)
			if err != nil {
				t.Fatal(err)
			}
			pending, err := s.PendingThrough(ctx, before.Sequence, 0, 128)
			if err != nil || len(pending) != tc.want || before.Pending != tc.want {
				t.Fatalf("%d pending records, %d counted, want %d: %v", len(pending), before.Pending, tc.want, err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if s, err = inbox.Open(ctx, opts); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			after, err := s.Stats(ctx)
			if err != nil || !after.Oldest.Equal(before.Oldest) {
				t.Fatalf("oldest pending = %s, want %s: %v", after.Oldest, before.Oldest, err)
			}
			after.Oldest = before.Oldest
			if after != before {
				t.Fatalf("running accounting %+v, reopened storage %+v", before, after)
			}
			again, err := s.PendingThrough(ctx, after.Sequence, pending[0].Receipt.Sequence, 128)
			if err != nil || len(again) != tc.want-1 || again[0].Receipt != pending[1].Receipt {
				t.Fatalf("reopened page = %d records, %v", len(again), err)
			}
		})
	}
}

func TestRetainedRecordsDoNotSlowLocalOperations(t *testing.T) {
	ctx := t.Context()
	s, err := inbox.Open(ctx, roomy(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	receipts := fill(t, s, 0, 64)
	version, next := uint64(0), 0
	operations := []struct {
		name string
		run  func() error
	}{
		{"checkpoint", func() error {
			_, err := s.Accept(ctx, inbox.Batch{Changes: []inbox.Change{{Namespace: "cursor", Key: "source", Expected: version, Data: []byte("page")}}})
			version++
			return err
		}},
		{"outcome", func() error {
			next++
			return s.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipts[next-1].ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored"}})
		}},
		{"status", func() error { _, err := s.Stats(ctx); return err }},
		{"page", func() error { _, err := s.PendingThrough(ctx, 1<<40, 0, 1); return err }},
	}
	measure := func() []float64 {
		var out []float64
		for _, op := range operations {
			out = append(out, testing.AllocsPerRun(5, func() {
				if err := op.run(); err != nil {
					t.Fatal(err)
				}
			}))
		}
		return out
	}
	few := measure()
	receipts = append(receipts, fill(t, s, 64, 2112)...)
	many := measure()
	for i, op := range operations {
		t.Logf("%s: %.0f allocations over 64 records, %.0f over 2112", op.name, few[i], many[i])
		if many[i] > 4*few[i]+200 {
			t.Errorf("%s allocates %.0f times over 2112 retained records and %.0f over 64", op.name, many[i], few[i])
		}
	}
}
