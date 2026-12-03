//go:build integration

package db_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/poll"
)

func TestBurstReuseAndIdleRelease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		idle  time.Duration
		bound time.Duration
	}{
		{"initial target", db.IdleExpiry, 35 * time.Second},
		{"configured expiry", 100 * time.Millisecond, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := db.PoolConfig(dbtest.URL(t))
			if err != nil {
				t.Fatal(err)
			}
			cfg.MaxConnIdleTime = tc.idle
			cfg.ConnConfig.RuntimeParams["application_name"] = dbtest.UniqueID()
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			ctx := db.WithWake(t.Context(), db.Demand)
			held := make([]*pgxpool.Conn, 0, 3)
			for range 3 {
				conn, err := pool.Acquire(ctx)
				if err != nil {
					for _, acquired := range held {
						acquired.Release()
					}
					t.Fatal(err)
				}
				held = append(held, conn)
			}
			for _, conn := range held {
				conn.Release()
			}
			var first uint32
			for range 8 {
				var pid uint32
				if err := pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
					t.Fatal(err)
				}
				if first == 0 {
					first = pid
				}
				if first != pid {
					t.Fatalf("burst changed backend from %d to %d", first, pid)
				}
			}
			activity := db.PoolActivity(pool)
			burst := activity.Snapshot()
			if burst.Opened != 3 || burst.Reasons[db.Demand].Queries != 8 {
				t.Fatalf("burst accounting: %+v", burst)
			}
			lastUse := time.Now()
			poll.Within(t, "all idle sockets to close", tc.bound, func() bool {
				return pool.Stat().TotalConns() == 0 && activity.Snapshot().Live == 0
			})
			if elapsed := time.Since(lastUse); elapsed < tc.idle {
				t.Fatalf("connection closed after %v before expiry %v", elapsed, tc.idle)
			}
			admin := dbtest.Pool(t)
			var remaining int
			if err := admin.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name=$1", cfg.ConnConfig.RuntimeParams["application_name"]).Scan(&remaining); err != nil {
				t.Fatal(err)
			}
			if remaining != 0 {
				t.Fatalf("%d idle backends remain in Postgres", remaining)
			}
			quiet := activity.Snapshot()
			timer := time.NewTimer(2 * cfg.HealthCheckPeriod)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
			after := activity.Snapshot()
			if after.Live != 0 || after.Opened != quiet.Opened || after.Writes != quiet.Writes {
				t.Fatalf("quiet cleanup opened or exercised sockets: before=%+v after=%+v", quiet, after)
			}
		})
	}
}

func TestOperationReasonsAndDedicatedConnections(t *testing.T) {
	pool := dbtest.Pool(t)
	activity := db.PoolActivity(pool)
	if activity.Snapshot().Reasons[db.Startup].Queries == 0 {
		t.Fatal("startup validation is not accounted")
	}
	for _, reason := range []db.WakeReason{db.Ingestion, db.Distillation, db.Assertion, db.Housekeeping, db.Projection, db.Authorization, db.Demand, db.Diagnostic, db.OwnershipRecovery} {
		t.Run(string(reason), func(t *testing.T) {
			before := activity.Snapshot()
			ctx := db.WithWake(t.Context(), reason)
			var value string
			if err := pool.QueryRow(ctx, "SELECT 'private-content-marker'::text").Scan(&value); err != nil {
				t.Fatal(err)
			}
			after := activity.Snapshot()
			if after.Reasons[reason].Queries != before.Reasons[reason].Queries+1 {
				t.Fatalf("missing reason %s: %+v", reason, after)
			}
		})
	}
	t.Run("ownership recovery", func(t *testing.T) {
		before := activity.Snapshot()
		ctx := db.WithWake(t.Context(), db.Ingestion)
		if err := db.CommitBarrier(pool)(ctx, dbtest.UniqueID(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		after := activity.Snapshot()
		if after.Reasons[db.OwnershipRecovery].Queries <= before.Reasons[db.OwnershipRecovery].Queries ||
			after.Reasons[db.Ingestion] != before.Reasons[db.Ingestion] ||
			after.Reasons[db.Demand] != before.Reasons[db.Demand] {
			t.Fatalf("ownership recovery activity misclassified: before=%+v after=%+v", before, after)
		}
	})
	ctx := db.WithWake(t.Context(), db.Distillation)
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	before := activity.Snapshot()
	if _, err := conn.Exec(ctx, "LISTEN hearsay_test_activity"); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := conn.WaitForNotification(wait); err == nil {
		t.Fatal("listener ignored cancellation")
	}
	closeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	if err := conn.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	after := activity.Snapshot()
	if after.Live != before.Live-1 || after.Closed != before.Closed+1 {
		t.Fatalf("dedicated socket was not released: before=%+v after=%+v", before, after)
	}
	data, err := json.Marshal(after)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"private-content-marker", "SELECT", "postgres://", "password"} {
		if strings.Contains(string(data), secret) {
			t.Fatalf("activity exposed %q: %s", secret, data)
		}
	}
}

func TestAccountingIncludesBatchCopyPrepareAndRawProtocol(t *testing.T) {
	pool := dbtest.Pool(t)
	ctx := db.WithWake(t.Context(), db.Projection)
	acquired, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer acquired.Release()
	conn := acquired.Conn()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "CREATE TEMP TABLE probe_accounting(value integer) ON COMMIT DROP"); err != nil {
		t.Fatal(err)
	}
	activity := db.PoolActivity(pool)
	for _, tc := range []struct {
		name  string
		run   func() error
		count func(db.OperationCounts) uint64
	}{
		{"batch", func() error {
			batch := &pgx.Batch{}
			batch.Queue("SELECT 1")
			batch.Queue("SELECT 2")
			return conn.SendBatch(ctx, batch).Close()
		}, func(c db.OperationCounts) uint64 { return c.Batches }},
		{"copy", func() error {
			_, err := conn.CopyFrom(ctx, pgx.Identifier{"probe_accounting"}, []string{"value"}, pgx.CopyFromRows([][]any{{1}, {2}}))
			return err
		}, func(c db.OperationCounts) uint64 { return c.Copies }},
		{"prepare", func() error { _, err := conn.Prepare(ctx, "probe_accounting", "SELECT 3"); return err }, func(c db.OperationCounts) uint64 { return c.Prepares }},
		{"raw protocol", func() error { _, err := conn.PgConn().Exec(ctx, "SELECT 4").ReadAll(); return err }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := activity.Snapshot()
			if err := tc.run(); err != nil {
				t.Fatal(err)
			}
			after := activity.Snapshot()
			if after.Writes <= before.Writes || after.Bytes <= before.Bytes {
				t.Fatalf("operation omitted from wire accounting: before=%+v after=%+v", before, after)
			}
			if tc.count != nil && tc.count(after.Reasons[db.Projection]) <= tc.count(before.Reasons[db.Projection]) {
				t.Fatalf("missing projection reason: %+v", after.Reasons)
			}
		})
	}
}
