//go:build integration

package window_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
)

func TestWindowFencePreventsStaleIngestionCommit(t *testing.T) {
	pool := dbtest.Scratch(t, "window_fence")
	store := controltest.Open(t)
	store.SetCommitBarrier(db.CommitBarrier(pool))
	fence, err := store.AcquireFence(t.Context(), "owner")
	if err != nil {
		t.Fatal(err)
	}
	source := dbtest.UniqueID()
	raw, err := json.Marshal(ingress.Envelope{Source: source, Caller: "owner", Payload: json.RawMessage("{}")})
	if err != nil {
		t.Fatal(err)
	}
	record := inbox.Record{Receipt: inbox.Receipt{ID: "fenced-" + source}, AppendRequest: inbox.AppendRequest{
		Kind: "ingest.custom", Owner: ingress.Owner(source, "owner"), Identity: "accepted", Payload: raw}}
	a := control.Assignment{ID: "ingestion", WindowID: "window", Stage: control.Ingest, Participant: "ingress",
		Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
	if _, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a); err != nil {
		t.Fatal(err)
	}
	written := make(chan struct{})
	release := make(chan struct{})
	committed := make(chan error, 1)
	writer := ingress.PostgresWriter{Pool: pool, Replay: func(ctx context.Context, tx pgx.Tx, _ string, _ ingress.Envelope) (inbox.Outcome, error) {
		ev := connector.Event{Source: source, NativeID: "event", Kind: connector.KindTombstone, Time: time.Now(),
			ACL: connector.ACL{{Kind: connector.ACLPublic}}, Payload: connector.Payload{Artifact: "event", Target: "removed",
				Container: connector.Container{Kind: connector.ContainerFolder, NativeID: "folder"}}}
		if _, err := l0.New(tx).Append(ctx, ev); err != nil {
			return inbox.Outcome{}, err
		}
		close(written)
		select {
		case <-release:
		case <-ctx.Done():
			return inbox.Outcome{}, ctx.Err()
		}
		return inbox.Outcome{Status: inbox.Committed, Code: "stored"}, nil
	}}
	stop := launch(t, func(ctx context.Context) error {
		return control.RunParticipant(ctx, store, a.Participant, []control.Stage{control.Ingest},
			func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
				_, err := writer.Commit(ctx, record)
				committed <- err
				return control.StageResult{Complete: err == nil}, err
			})
	})
	defer stop()
	select {
	case <-written:
	case err := <-committed:
		t.Fatalf("ingestion returned before commit checkpoint: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("ingestion transaction did not reach commit boundary")
	}
	if _, err := store.AcquireFence(t.Context(), "replacement"); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-committed:
		if !errors.Is(err, inbox.ErrFenced) && !errors.Is(err, context.Canceled) {
			t.Fatalf("stale transaction = %v, want ownership refusal", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stale transaction did not stop")
	}
	var count int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM l0_events WHERE source = $1", source).Scan(&count); err != nil || count != 0 {
		t.Fatalf("stale ingestion events = %d, %v", count, err)
	}
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM ingestion_replay WHERE receipt = $1", record.Receipt.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("stale receipt ledger = %d, %v", count, err)
	}
	stop()
}
