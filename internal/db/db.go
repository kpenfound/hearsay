package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Querier is what a layer's store runs its statements on: a pgx pool, or a
// transaction taken from one, so that a write and the work enqueued for it can
// be one transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

var (
	_ Querier = (*pgxpool.Pool)(nil)
	_ Querier = (pgx.Tx)(nil)
)

// ErrNoDatabaseURL is returned when a command that needs Postgres was given no
// connection URL. It is a sentinel so that a caller can tell "you have not
// configured a database" from "the database refused me".
var ErrNoDatabaseURL = errors.New("no database url: pass --database-url or set HEARSAY_DATABASE_URL")

// Open opens the pool and proves reachability without reading the schema.
// Administrative callers may use it on an unmigrated database; service
// commands use [Connect].
//
// Errors never carry the URL: pgx redacts the password from its own parse
// errors, and nothing here puts the string back in.
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	if url == "" {
		return nil, ErrNoDatabaseURL
	}
	cfg, err := PoolConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parsing the database url: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connecting to postgres: %w", err)
	}
	if err := pool.Ping(validationContext(ctx)); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connecting to postgres: %w", err)
	}
	return pool, nil
}

// Connect opens the pool and refuses a database whose schema is older than the
// migrations this binary carries: a service verifies, it does not
// migrate. A database newer than the binary is allowed, so that a rollout can
// be migrated forward before every replica has been replaced.
func Connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	pool, err := Open(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := CheckSchema(validationContext(ctx), pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// IdleExpiry is the initial pooled idle connection target.
const IdleExpiry = 30 * time.Second

// IdleCleanupPeriod bounds the local cleanup scan interval.
const IdleCleanupPeriod = time.Second

// PoolConfig applies quiet pool policy and attaches content-free accounting.
// An explicit pool_max_conn_idle_time overrides the initial expiry target.
// Both minimums are always zero; cleanup never opens connections or pings.
func PoolConfig(url string) (*pgxpool.Config, error) {
	if url == "" {
		return nil, ErrNoDatabaseURL
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parsing the database url: %w", err)
	}
	base, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parsing the database parameters: %w", err)
	}
	if _, explicit := base.RuntimeParams["pool_max_conn_idle_time"]; !explicit {
		cfg.MaxConnIdleTime = IdleExpiry
	}
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.HealthCheckPeriod = min(IdleCleanupPeriod, cfg.MaxConnIdleTime)
	if cfg.HealthCheckPeriod <= 0 {
		return nil, errors.New("pool idle expiry must be positive")
	}
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
	activity := &Activity{}
	cfg.ConnConfig.Tracer = activity
	cfg.ConnConfig.DialFunc = activity.dial(cfg.ConnConfig.DialFunc)
	return cfg, nil
}

// PoolActivity returns the shared pool and dedicated connection accountant.
func PoolActivity(pool *pgxpool.Pool) *Activity {
	if pool == nil {
		return nil
	}
	activity, _ := pool.Config().ConnConfig.Tracer.(*Activity)
	return activity
}

func validationContext(ctx context.Context) context.Context {
	if wake(ctx) == Diagnostic {
		return ctx
	}
	return WithWake(ctx, Startup)
}
