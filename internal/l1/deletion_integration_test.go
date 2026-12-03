//go:build integration

package l1_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
)

func TestDeletedProvenanceRejectsDelayedDocumentWrites(t *testing.T) {
	for _, name := range []string{"replacing retained document", "recreating removed document", "transaction prepared before deletion"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Scratch(t, "deleted_provenance")
			fake := connector.NewFake(connector.SourceConfig{ID: "deleted"})
			event := fake.NewEvent(connector.KindIssue, "issue", "private text")
			event.ID = connector.EventID(event.Source, event.NativeID)
			if _, err := l0.New(pool).Append(ctx, event); err != nil {
				t.Fatal(err)
			}
			doc, err := l1.Build(l1.Input{Root: event})
			if err != nil {
				t.Fatal(err)
			}
			doc, _, err = doc.WithBody(l1.Body{Summary: "private text", OutcomeKind: l1.OutcomeNone})
			if err != nil {
				t.Fatal(err)
			}
			doc.ArtifactClass = config.ArtifactIssue
			if _, err := l1.New(pool).Put(ctx, doc); err != nil {
				t.Fatal(err)
			}
			writer := l1.New(pool)
			var prepared pgx.Tx
			if name == "transaction prepared before deletion" {
				prepared, err = pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = prepared.Rollback(ctx) }()
				if _, err := l0.New(prepared).Get(ctx, event.ID); err != nil {
					t.Fatal(err)
				}
				writer = l1.New(prepared)
			}
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = l0.Delete(ctx, tx, l0.Deletion{ID: "del_one", Operator: "owner", Reason: "forget", Selector: []byte(`{"Event":"` + event.ID + `"}`), Events: []string{event.ID}, Documents: []string{doc.ID}, Time: time.Now().UTC()})
			if err != nil {
				_ = tx.Rollback(ctx)
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if name == "recreating removed document" {
				if _, err := l1.New(pool).Delete(ctx, doc.ID); err != nil {
					t.Fatal(err)
				}
			}
			doc.Text = "late stale result"
			_, err = writer.Put(ctx, doc)
			if err == nil && prepared != nil {
				err = prepared.Commit(ctx)
			}
			if err == nil {
				t.Fatal("delayed document write restored deleted provenance")
			}
			var rows int
			err = pool.QueryRow(ctx, `SELECT count(*) FROM l1_docs WHERE id=$1 AND text='late stale result'`, doc.ID).Scan(&rows)
			if err != nil && err != pgx.ErrNoRows {
				t.Fatal(err)
			}
			if rows != 0 {
				t.Fatal("refused write left deleted content")
			}
		})
	}
}
