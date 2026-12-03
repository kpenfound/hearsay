//go:build integration

package window_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/queue"
)

type commitPause struct {
	reached chan struct{}
	release chan struct{}
	once    atomic.Bool
}

func (p *commitPause) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if q.SQL == "commit" && p.once.CompareAndSwap(false, true) {
		close(p.reached)
		<-p.release
	}
	return ctx
}

func (*commitPause) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestOwnershipWaitsForAuthoritativeCommit(t *testing.T) {
	for _, tc := range []struct{ path, change string }{{"replay", "ownership"}, {"worker", "ownership"}, {"replay", "revocation"}, {"worker", "revocation"}, {"pool enqueue", "ownership"}} {
		path := tc.path
		t.Run(path+"/"+tc.change, func(t *testing.T) {
			pause := &commitPause{reached: make(chan struct{}), release: make(chan struct{})}
			cfg, err := pgxpool.ParseConfig(dbtest.URL(t))
			if err != nil {
				t.Fatal(err)
			}
			cfg.ConnConfig.Tracer = pause
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			store := controltest.Open(t)
			store.SetCommitBarrier(db.CommitBarrier(pool))
			fence, err := store.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "writer", Stage: control.Ingest, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			version, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a)
			if err != nil {
				t.Fatal(err)
			}
			kind := queue.Kind{Name: dbtest.UniqueID()}
			written := make(chan error, 1)
			stop := launch(t, func(ctx context.Context) error {
				return control.RunParticipant(ctx, store, a.Participant, []control.Stage{a.Stage}, func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
					apply := func(tx pgx.Tx) error {
						_, err := queue.Enqueue(ctx, tx, queue.Request{Kind: kind, TargetID: "effect"})
						return err
					}
					var err error
					if path == "pool enqueue" {
						_, err = queue.Enqueue(ctx, pool, queue.Request{Kind: kind, TargetID: "effect"})
					} else if path == "worker" {
						err = queue.InJobTransaction(ctx, pool, apply)
					} else {
						record := inbox.Record{Receipt: inbox.Receipt{ID: kind.Name}, AppendRequest: inbox.AppendRequest{Kind: "ingest.test", Owner: "owner", Identity: "event"}}
						_, err = l0.Replay(ctx, pool, record, func(_ context.Context, tx pgx.Tx) (inbox.Outcome, error) {
							ev := connector.Event{Source: kind.Name, NativeID: "event", Kind: connector.KindTombstone, Time: time.Now(), ACL: connector.ACL{{Kind: connector.ACLPublic}}, Payload: connector.Payload{Artifact: "event", Target: "removed", Container: connector.Container{Kind: connector.ContainerFolder, NativeID: "folder"}}}
							if _, err := l0.New(tx).Append(ctx, ev); err != nil {
								return inbox.Outcome{}, err
							}
							return inbox.Outcome{Status: inbox.Committed, Code: "stored"}, apply(tx)
						})
					}
					written <- err
					return control.StageResult{Complete: err == nil}, err
				})
			})
			defer stop()
			released := false
			defer func() {
				if !released {
					close(pause.release)
				}
			}()
			select {
			case <-pause.reached:
			case err := <-written:
				t.Fatalf("writer before COMMIT: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("writer did not reach COMMIT")
			}
			replaced := make(chan error, 1)
			go func() {
				var err error
				if tc.change == "ownership" {
					_, err = store.AcquireFence(t.Context(), "replacement")
				} else {
					_, err = control.Put(t.Context(), store, control.Assignments, a.Participant, version, fence, control.Assignment{})
				}
				replaced <- err
			}()
			observer := dbtest.Pool(t)
			poll.Within(t, "replacement blocked at commit boundary", 5*time.Second, func() bool {
				select {
				case err := <-replaced:
					t.Fatalf("replacement became effective before transaction finished: %v", err)
				default:
				}
				var waiting bool
				if err := observer.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE '%pg_advisory_xact_lock%')`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				return waiting
			})
			stats, err := store.Stats(t.Context())
			if err != nil || stats.Fence != fence {
				t.Fatalf("in-flight ownership = %+v, %v", stats, err)
			}
			close(pause.release)
			released = true
			var writeErr error
			select {
			case writeErr = <-written:
			case <-time.After(10 * time.Second):
				t.Fatal("writer did not finish")
			}
			select {
			case err := <-replaced:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("replacement did not finish")
			}
			var effects int
			if err := observer.QueryRow(t.Context(), "SELECT count(*) FROM queue_job WHERE kind=$1", kind.Name).Scan(&effects); err != nil {
				t.Fatal(err)
			}
			if (writeErr == nil && effects != 1) || (writeErr != nil && effects != 0) {
				t.Fatalf("committed effects = %d, write error = %v", effects, writeErr)
			}
			if path == "replay" {
				var events, ledgers int
				if err := observer.QueryRow(t.Context(), "SELECT count(*) FROM l0_events WHERE source=$1", kind.Name).Scan(&events); err != nil {
					t.Fatal(err)
				}
				if err := observer.QueryRow(t.Context(), "SELECT count(*) FROM ingestion_replay WHERE receipt=$1", kind.Name).Scan(&ledgers); err != nil {
					t.Fatal(err)
				}
				if events != effects || ledgers != effects {
					t.Fatalf("replay atomicity: events=%d,ledger=%d,jobs=%d", events, ledgers, effects)
				}
			}
			stop()
		})
	}
}
