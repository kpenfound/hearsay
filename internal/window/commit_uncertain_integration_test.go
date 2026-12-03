//go:build integration

package window_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/queue"
)

func TestUncertainCommitRetainsReservationUntilRecovery(t *testing.T) {
	for _, finish := range []string{"cancelled commit", "lost release"} {
		t.Run(finish, func(t *testing.T) {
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
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test", MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			store, err := inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			fence, err := store.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "writer", Stage: control.Assert, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			if _, err := control.Put(t.Context(), store, control.Assignments, a.Participant, 0, fence, a); err != nil {
				t.Fatal(err)
			}
			var backend inbox.Backend = store
			if finish == "lost release" {
				backend = releaseUnavailable{Backend: store}
			}
			kind := queue.Kind{Name: dbtest.UniqueID()}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := make(chan error, 1)
			written := make(chan error, 1)
			go func() {
				stopped <- control.RunParticipant(ctx, backend, a.Participant, []control.Stage{a.Stage}, func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
					err := queue.InJobTransaction(ctx, pool, func(tx pgx.Tx) error {
						_, err := queue.Enqueue(ctx, tx, queue.Request{Kind: kind, TargetID: "effect"})
						return err
					})
					written <- err
					cancel()
					return control.StageResult{}, err
				})
			}()
			select {
			case <-pause.reached:
			case err := <-written:
				t.Fatalf("writer stopped before COMMIT: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("writer did not reach COMMIT")
			}
			if finish == "cancelled commit" {
				cancel()
			}
			close(pause.release)
			select {
			case err := <-written:
				if err == nil {
					t.Fatal("uncertain transaction reported success")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("transaction did not stop")
			}
			select {
			case err := <-stopped:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("participant did not stop")
			}
			stats, err := store.Stats(t.Context())
			if err != nil || stats.Reservations != 1 || stats.Handoff {
				t.Fatalf("uncertain reservation = %+v, %v", stats, err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			stats, err = store.Stats(t.Context())
			if err != nil || stats.Reservations != 1 {
				t.Fatalf("reopened reservation = %+v, %v", stats, err)
			}
			store.SetCommitBarrier(db.CommitBarrier(pool))
			if _, err := store.AcquireFence(t.Context(), "replacement"); err != nil {
				t.Fatal(err)
			}
			stats, err = store.Stats(t.Context())
			if err != nil || stats.Reservations != 0 || stats.Handoff || stats.Fence <= fence {
				t.Fatalf("recovered reservation = %+v, %v", stats, err)
			}
			var effects int
			if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM queue_job WHERE kind=$1", kind.Name).Scan(&effects); err != nil {
				t.Fatal(err)
			}
			want := 0
			if finish == "lost release" {
				want = 1
			}
			if effects != want {
				t.Fatalf("authoritative effects = %d, want %d", effects, want)
			}
		})
	}
}

type releaseUnavailable struct{ inbox.Backend }

func (releaseUnavailable) ReleaseCommit(context.Context, inbox.CommitPermit) error {
	return inbox.ErrStorage
}
