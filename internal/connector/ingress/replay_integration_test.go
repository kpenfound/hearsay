//go:build integration

package ingress_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/conversation"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/queue"
)

type lostLocalOutcome struct{ inbox.Backend }

func (lostLocalOutcome) RecordOutcome(context.Context, inbox.OutcomeRequest) error {
	return errors.New("owner stopped before local completion")
}

func receiptOutcome(t *testing.T, backend inbox.Backend, source string, receipt inbox.Receipt) inbox.Outcome {
	t.Helper()
	record, err := backend.LookupReceipt(t.Context(), ingress.Owner(source, "agent"), receipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	return record.Outcome
}

func storedCount(t *testing.T, pool *pgxpool.Pool, source string) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM l0_events WHERE source=$1", source).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestReplayRecoversCommittedReceiptAfterRetainedRestart(t *testing.T) {
	for _, name := range []string{"normalized event", "conversation revision"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Pool(t)
			source := dbtest.UniqueID()
			opts := localOptions(t)
			backend, err := inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			writer := &ingress.PostgresWriter{Pool: pool}
			var first, later inbox.Receipt
			if name == "normalized event" {
				q := eventQueue(backend, source)
				first = accept(t, q, "one", event(source, "one"))
				later = accept(t, q, "two", event(source, "two"))
			} else {
				q, c := conversationQueue(t, backend, source)
				raw := []byte(`{"owner":"owner","conversation":"c","exchange":"x","role":"owner","time":"2026-11-02T09:00:00Z","text":"first"}`)
				first, err = q.Accept(ctx, "agent", "one", raw)
				if err != nil {
					t.Fatal(err)
				}
				later, err = q.Accept(ctx, "agent", "two", []byte(strings.Replace(string(raw), "first", "second", 1)))
				if err != nil {
					t.Fatal(err)
				}
				writer.Replay = func(ctx context.Context, tx pgx.Tx, _ string, env ingress.Envelope) (inbox.Outcome, error) {
					return c.ReplayAccepted(ctx, l0.New(tx), env.Caller, env.Payload)
				}
			}
			drainer := ingress.Drainer{Backend: lostLocalOutcome{backend}, Writer: writer}
			result, err := drainer.DrainThrough(ctx, first.Sequence, 0)
			if err == nil || result.Complete() || result.Unresolved != 1 {
				t.Fatalf("lost completion = %+v, %v; want unresolved", result, err)
			}
			if got := storedCount(t, pool, source); got != 1 {
				t.Fatalf("events after lost completion = %d; want 1", got)
			}
			if got := receiptOutcome(t, backend, source, later); got.Status != inbox.Pending {
				t.Fatalf("record above cutoff = %+v; want pending", got)
			}
			if err := backend.Close(); err != nil {
				t.Fatal(err)
			}
			backend = openInbox(t, opts)
			drainer.Backend = backend
			result, err = drainer.DrainThrough(ctx, later.Sequence, 0)
			if err != nil || !result.Complete() || result.Committed != 2 {
				t.Fatalf("restarted drain = %+v, %v", result, err)
			}
			if got := storedCount(t, pool, source); got != 2 {
				t.Fatalf("events after recovery = %d; want 2", got)
			}
			out := receiptOutcome(t, backend, source, first)
			if out.Status != inbox.Committed || out.Code != "stored" || out.Reference == "" {
				t.Fatalf("recovered outcome = %+v; want original stored outcome", out)
			}
			original, err := l0.New(pool).Get(ctx, out.Reference)
			if err != nil {
				t.Fatal(err)
			}
			if name == "conversation revision" {
				current, ok, err := l0.New(pool).CurrentArtifact(ctx, source, original.Payload.Artifact)
				if err != nil || !ok || current.Payload.Text != "second" {
					t.Fatalf("current revision = %+v, %v, %v", current, ok, err)
				}
			}
			if result, err := drainer.DrainThrough(ctx, later.Sequence, 0); err != nil || !result.Complete() || result.Committed != 0 {
				t.Fatalf("completed replay = %+v, %v", result, err)
			}
		})
	}
}

func TestReplayPreservesTombstonesAndDeterministicRefusals(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.Pool(t)
	source := dbtest.UniqueID()
	backend := openInbox(t, localOptions(t))
	q := eventQueue(backend, source)
	ev := event(source, "one")
	first := accept(t, q, "one", ev)
	conflict := ev
	conflict.Payload.Text = "rewritten identity"
	refused := accept(t, q, "conflict", conflict)
	tomb := event(source, "one-deleted")
	tomb.Kind = connector.KindTombstone
	tomb.Payload.Target = "one"
	tomb.Payload.Text = ""
	deleted := accept(t, q, "tombstone", tomb)
	cutoff, err := backend.CaptureCutoff(ctx, "window")
	if err != nil {
		t.Fatal(err)
	}
	future := event(source, "one@future")
	future.Payload.Artifact = "one"
	future.Payload.Revision = &connector.Revision{Token: "future", EditedAt: ev.Time.Add(time.Hour)}
	later := accept(t, q, "future", future)
	drainer := ingress.Drainer{Backend: backend, Writer: &ingress.PostgresWriter{Pool: pool}}
	result, err := drainer.DrainThrough(ctx, cutoff, 0)
	if err != nil || !result.Complete() || result.Committed != 2 || result.Terminal != 1 {
		t.Fatalf("DrainThrough() = %+v, %v", result, err)
	}
	if got := receiptOutcome(t, backend, source, refused); got.Status != inbox.Terminal || got.Code != "rewrite" {
		t.Fatalf("conflict = %+v", got)
	}
	if got := receiptOutcome(t, backend, source, later); got.Status != inbox.Pending {
		t.Fatalf("above cutoff = %+v", got)
	}
	if _, err := l0.New(pool).Get(ctx, connector.EventID(source, ev.NativeID)); !errors.Is(err, l0.ErrRetracted) {
		t.Fatalf("Get(tombstoned) = %v", err)
	}
	if _, err := l0.New(pool).Get(ctx, connector.EventID(source, tomb.NativeID)); err != nil {
		t.Fatal(err)
	}
	if first.Sequence >= deleted.Sequence || deleted.Sequence > cutoff {
		t.Fatal("accepted order does not match cutoff")
	}
	result, err = drainer.DrainThrough(ctx, later.Sequence, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("future drain = %+v, %v", result, err)
	}
	current, ok, err := l0.New(pool).CurrentArtifact(ctx, source, "one")
	if err != nil || !ok || current.NativeID != future.NativeID {
		t.Fatalf("admissible future revision = %+v, %v, %v", current, ok, err)
	}
}

func TestReplayRollsBackEventAndLedgerTogether(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.Pool(t)
	source := dbtest.UniqueID()
	ev := event(source, "one")
	record := inbox.Record{Receipt: inbox.Receipt{ID: dbtest.UniqueID()}, AppendRequest: inbox.AppendRequest{Kind: ingress.EventKind, Owner: "owner", Identity: "one", Payload: []byte("{}")}}
	injected := errors.New("transaction failed after event append")
	kind := queue.Kind{Name: "ingress_" + source}
	jobs, err := queue.New(pool, queue.Config{Kind: kind})
	if err != nil {
		t.Fatal(err)
	}
	enqueue := func(ctx context.Context, tx pgx.Tx) error {
		_, err := queue.Enqueue(ctx, tx, queue.Request{Kind: kind, TargetID: source})
		return err
	}
	_, err = l0.Replay(ctx, pool, record, func(ctx context.Context, tx pgx.Tx) (inbox.Outcome, error) {
		if err := l0.New(tx).Emit(ctx, ev); err != nil {
			return inbox.Outcome{}, err
		}
		if err := enqueue(ctx, tx); err != nil {
			return inbox.Outcome{}, err
		}
		return inbox.Outcome{}, injected
	})
	if !errors.Is(err, injected) {
		t.Fatalf("Replay() = %v", err)
	}
	if got := storedCount(t, pool, source); got != 0 {
		t.Fatalf("rolled back events = %d; want 0", got)
	}
	pending, err := jobs.List(ctx, queue.StatePending, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("rolled back jobs = %+v, %v", pending, err)
	}
	var ledger int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM ingestion_replay WHERE receipt=$1", record.Receipt.ID).Scan(&ledger); err != nil || ledger != 0 {
		t.Fatalf("rolled back ledger = %d, %v", ledger, err)
	}
	out, err := l0.Replay(ctx, pool, record, func(ctx context.Context, tx pgx.Tx) (inbox.Outcome, error) {
		if err := l0.New(tx).Emit(ctx, ev); err != nil {
			return inbox.Outcome{}, err
		}
		if err := enqueue(ctx, tx); err != nil {
			return inbox.Outcome{}, err
		}
		return inbox.Outcome{Status: inbox.Committed, Code: "stored", Reference: connector.EventID(source, ev.NativeID)}, nil
	})
	if err != nil || out.Status != inbox.Committed || storedCount(t, pool, source) != 1 {
		t.Fatalf("recovery = %+v, %v", out, err)
	}
	claimed, err := jobs.Claim(ctx)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim() = %+v, %v; want one coupled job", claimed, err)
	}
	if completed, err := jobs.Complete(ctx, claimed[0]); err != nil || !completed {
		t.Fatalf("Complete() = %v, %v", completed, err)
	}
	_, err = l0.Replay(ctx, pool, record, func(ctx context.Context, tx pgx.Tx) (inbox.Outcome, error) {
		if err := enqueue(ctx, tx); err != nil {
			return inbox.Outcome{}, err
		}
		return out, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	pending, err = jobs.List(ctx, queue.StatePending, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("jobs recreated by replay = %+v, %v; want none", pending, err)
	}
}

func TestReplayProcessCrash(t *testing.T) {
	if directory := os.Getenv("HEARSAY_INGRESS_CRASH_DIR"); directory != "" {
		backend, err := inbox.Open(t.Context(), inbox.Options{Directory: directory, Deployment: "test", ConfigDigest: "digest", MaxBytes: 8 << 20, MaxPending: 512, MaxPayload: 1 << 16, OutcomeRetention: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		records, err := backend.PendingThrough(t.Context(), 1, 0, 1)
		if err != nil || len(records) != 1 {
			t.Fatalf("child pending = %+v, %v", records, err)
		}
		writer := ingress.PostgresWriter{Pool: dbtest.Pool(t)}
		if _, err := writer.Commit(t.Context(), records[0]); err != nil {
			t.Fatal(err)
		}
		os.Exit(79)
	}
	ctx := t.Context()
	pool := dbtest.Pool(t)
	source := dbtest.UniqueID()
	opts := localOptions(t)
	backend, err := inbox.Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	q := eventQueue(backend, source)
	receipt := accept(t, q, "one", event(source, "one"))
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestReplayProcessCrash$")
	cmd.Env = append(os.Environ(), "HEARSAY_INGRESS_CRASH_DIR="+opts.Directory)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 79 {
		t.Fatalf("crash child = %v: %s", err, output)
	}
	backend = openInbox(t, opts)
	if out := receiptOutcome(t, backend, source, receipt); out.Status != inbox.Pending {
		t.Fatalf("receipt after crash = %+v; want pending", out)
	}
	drainer := ingress.Drainer{Backend: backend, Writer: &ingress.PostgresWriter{Pool: pool}}
	result, err := drainer.DrainThrough(ctx, receipt.Sequence, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("recovery drain = %+v, %v", result, err)
	}
	if out := receiptOutcome(t, backend, source, receipt); out.Status != inbox.Committed || out.Code != "stored" {
		t.Fatalf("receipt after recovery = %+v; want original committed outcome", out)
	}
	if count := storedCount(t, pool, source); count != 1 {
		t.Fatalf("events after crash/replay = %d; want 1", count)
	}
}

func conversationQueue(t *testing.T, backend inbox.Backend, source string) (connector.Acceptance, *conversation.Connector) {
	t.Helper()
	src := connector.SourceConfig{ID: source, Type: conversation.Type, Containers: []string{"owner"}, Settings: json.RawMessage(`{"owner":"owner","agents":["agent"]}`)}
	c, err := conversation.New(src, []principal.Principal{
		{ID: "owner", Kind: principal.KindHuman, Identities: []principal.Identity{{Source: source, NativeID: "owner"}}},
		{ID: "agent", Kind: principal.KindAgent, TokenEnv: "TOKEN", Identities: []principal.Identity{{Source: source, NativeID: "agent"}}},
	}, func(string) (string, bool) { return "agent-token", true })
	if err != nil {
		t.Fatal(err)
	}
	var q connector.Acceptance
	c.HandlerQueued(func(source, kind string, validate func(string, []byte) error) connector.Acceptance {
		q = ingress.Factory(backend, nil)(source, kind, validate)
		return q
	})
	return q, c
}

func TestConversationReplayRevisionHistoryAndPermanentDeletion(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.Pool(t)
	source := dbtest.UniqueID()
	backend := openInbox(t, localOptions(t))
	q, c := conversationQueue(t, backend, source)
	writer := &ingress.PostgresWriter{Pool: pool, Replay: func(ctx context.Context, tx pgx.Tx, _ string, env ingress.Envelope) (inbox.Outcome, error) {
		return c.ReplayAccepted(ctx, l0.New(tx), env.Caller, env.Payload)
	}}
	var receipts []inbox.Receipt
	for _, tt := range []struct{ name, text string }{
		{"first", "first"}, {"rewrite", "second"}, {"return", "first"}, {"unchanged", "first"},
	} {
		raw := []byte(`{"owner":"owner","conversation":"c","exchange":"x","role":"owner","time":"2026-11-02T09:00:00Z","text":"` + tt.text + `"}`)
		receipt, err := q.Accept(ctx, "agent", tt.name, raw)
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, receipt)
	}
	drainer := ingress.Drainer{Backend: backend, Writer: writer}
	result, err := drainer.DrainThrough(ctx, receipts[3].Sequence, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("revision drain = %+v, %v", result, err)
	}
	first := receiptOutcome(t, backend, source, receipts[0])
	returned := receiptOutcome(t, backend, source, receipts[2])
	unchanged := receiptOutcome(t, backend, source, receipts[3])
	if first.Reference == returned.Reference || returned.Reference != unchanged.Reference || unchanged.Code != "unchanged" || storedCount(t, pool, source) != 3 {
		t.Fatalf("revision outcomes first=%+v returned=%+v unchanged=%+v", first, returned, unchanged)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	ids := []string{first.Reference, returned.Reference, receiptOutcome(t, backend, source, receipts[1]).Reference}
	if _, err := l0.Delete(ctx, tx, l0.Deletion{ID: "del_" + source, Operator: "owner", Reason: "remove message", Selector: json.RawMessage(`{}`), Events: ids, Time: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ name, text string }{{"same deleted message", "first"}, {"changed deleted message", "changed"}} {
		t.Run(tt.name, func(t *testing.T) {
			raw := []byte(`{"owner":"owner","conversation":"c","exchange":"x","role":"owner","time":"2026-11-02T09:00:00Z","text":"` + tt.text + `"}`)
			receipt, err := q.Accept(t.Context(), "agent", tt.name, raw)
			if err != nil {
				t.Fatal(err)
			}
			result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0)
			if err != nil || !result.Complete() || result.Terminal != 1 {
				t.Fatalf("deleted drain = %+v, %v", result, err)
			}
			out := receiptOutcome(t, backend, source, receipt)
			if out.Status != inbox.Terminal || out.Code != "deleted" {
				t.Fatalf("deleted receipt = %+v", out)
			}
			if got := storedCount(t, pool, source); got != 3 {
				t.Fatalf("events after deleted replay = %d; want 3 redacted revisions", got)
			}
			if _, err := l0.New(pool).Get(t.Context(), returned.Reference); !errors.Is(err, l0.ErrDeleted) {
				t.Fatalf("Get(deleted revision) = %v", err)
			}
		})
	}
}

func TestReplayCompletesMaximumLengthEventIdentity(t *testing.T) {
	pool := dbtest.Pool(t)
	source := dbtest.UniqueID()
	source += strings.Repeat("s", connector.MaxSourceIDLen-len(source))
	backend := openInbox(t, localOptions(t))
	q := eventQueue(backend, source)
	ev := event(source, strings.Repeat("ü", connector.MaxNativeIDLen/2))
	receipt := accept(t, q, "maximum-id", ev)
	drainer := ingress.Drainer{Backend: backend, Writer: &ingress.PostgresWriter{Pool: pool}}
	result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("maximum identity drain = %+v, %v", result, err)
	}
	out := receiptOutcome(t, backend, source, receipt)
	if out.Reference != connector.EventID(source, ev.NativeID) || len(out.Reference) != connector.MaxEventIDLen {
		t.Fatalf("receipt reference length = %d; want %d", len(out.Reference), connector.MaxEventIDLen)
	}
}
