package db

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// WakeReason identifies bounded, content-free database activity categories.
type WakeReason string

// Wake reasons distinguish validation, admitted stages and intentional demand.
const (
	Startup           WakeReason = "startup"
	Ingestion         WakeReason = "ingestion"
	Distillation      WakeReason = "distillation"
	Assertion         WakeReason = "assertion"
	Housekeeping      WakeReason = "housekeeping"
	Projection        WakeReason = "projection"
	Authorization     WakeReason = "authorization_reconciliation"
	Demand            WakeReason = "demand"
	WatchCatchUp      WakeReason = "watch_cache_miss"
	Diagnostic        WakeReason = "diagnostic"
	OwnershipRecovery WakeReason = "ownership_commit_recovery"
)

type reasonKey struct{}
type observerKey struct{}

// WithWake labels database work; unknown values are accounted as demand.
func WithWake(ctx context.Context, reason WakeReason) context.Context {
	return context.WithValue(ctx, reasonKey{}, reason)
}

func wake(ctx context.Context) WakeReason {
	reason, _ := ctx.Value(reasonKey{}).(WakeReason)
	switch reason {
	case Startup, Ingestion, Distillation, Assertion, Housekeeping, Projection, Authorization, Diagnostic, OwnershipRecovery, WatchCatchUp:
		return reason
	default:
		return Demand
	}
}

// WithDatabaseObserver reports completed operations to local service status.
// Observers must be concurrency safe and must not perform IO.
func WithDatabaseObserver(ctx context.Context, observe func(error)) context.Context {
	return context.WithValue(ctx, observerKey{}, observe)
}

func observeDatabase(ctx context.Context, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, pgx.ErrNoRows) {
		return
	}
	if observe, ok := ctx.Value(observerKey{}).(func(error)); ok {
		observe(err)
	}
}

// OperationCounts counts attempts without retaining SQL, arguments or errors.
type OperationCounts struct {
	Acquires uint64 `json:"acquires"`
	Connects uint64 `json:"connects"`
	Queries  uint64 `json:"queries"`
	Batches  uint64 `json:"batches"`
	Copies   uint64 `json:"copies"`
	Prepares uint64 `json:"prepares"`
}

// ActivitySnapshot includes pooled and dedicated sockets, including raw protocol writes.
type ActivitySnapshot struct {
	Reasons map[WakeReason]OperationCounts `json:"reasons"`
	Live    int64                          `json:"live_connections"`
	Opened  uint64                         `json:"opened_connections"`
	Closed  uint64                         `json:"closed_connections"`
	Writes  uint64                         `json:"socket_writes"`
	Bytes   uint64                         `json:"socket_bytes"`
}

// Activity is a concurrency-safe pgx tracer and socket accountant.
// Copies of a pool's connection configuration retain the same accountant.
type Activity struct {
	mu     sync.Mutex
	counts ActivitySnapshot
}

// Snapshot reads counters without database access.
func (a *Activity) Snapshot() ActivitySnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.counts
	out.Reasons = make(map[WakeReason]OperationCounts, len(a.counts.Reasons))
	for reason, counts := range a.counts.Reasons {
		out.Reasons[reason] = counts
	}
	return out
}

func (a *Activity) count(ctx context.Context, add func(*OperationCounts)) context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.counts.Reasons == nil {
		a.counts.Reasons = make(map[WakeReason]OperationCounts)
	}
	reason := wake(ctx)
	counts := a.counts.Reasons[reason]
	add(&counts)
	a.counts.Reasons[reason] = counts
	return ctx
}

// TraceQueryStart accounts Query, QueryRow and Exec attempts.
func (a *Activity) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return a.count(ctx, func(c *OperationCounts) { c.Queries++ })
}

// TraceQueryEnd reports the last observed operation result.
func (a *Activity) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	observeDatabase(ctx, data.Err)
}

// TraceConnectStart accounts pooled and dedicated connection attempts.
func (a *Activity) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	return a.count(ctx, func(c *OperationCounts) { c.Connects++ })
}

// TraceConnectEnd reports connection establishment failures.
func (a *Activity) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	if data.Err != nil {
		observeDatabase(ctx, data.Err)
	}
}

// TraceBatchStart accounts batch attempts.
func (a *Activity) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return a.count(ctx, func(c *OperationCounts) { c.Batches++ })
}

// TraceBatchQuery accounts individual batch statements.
func (a *Activity) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchQueryData) {
	a.count(ctx, func(c *OperationCounts) { c.Queries++ })
}

// TraceBatchEnd reports completed batches.
func (a *Activity) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	observeDatabase(ctx, data.Err)
}

// TraceCopyFromStart accounts bulk copy attempts.
func (a *Activity) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return a.count(ctx, func(c *OperationCounts) { c.Copies++ })
}

// TraceCopyFromEnd reports bulk copy results.
func (a *Activity) TraceCopyFromEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromEndData) {
	observeDatabase(ctx, data.Err)
}

// TracePrepareStart accounts explicit and automatic statement preparation.
func (a *Activity) TracePrepareStart(ctx context.Context, _ *pgx.Conn, _ pgx.TracePrepareStartData) context.Context {
	return a.count(ctx, func(c *OperationCounts) { c.Prepares++ })
}

// TracePrepareEnd reports statement preparation failures.
func (a *Activity) TracePrepareEnd(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareEndData) {
	if data.Err != nil {
		observeDatabase(ctx, data.Err)
	}
}

func (a *Activity) dial(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if tcp, ok := conn.(*net.TCPConn); ok {
			if err := tcp.SetKeepAlive(false); err != nil {
				_ = conn.Close()
				return nil, fmt.Errorf("disabling database TCP keepalive: %w", err)
			}
		}
		a.mu.Lock()
		a.counts.Opened++
		a.counts.Live++
		a.mu.Unlock()
		return &countedConn{Conn: conn, activity: a}, nil
	}
}

type countedConn struct {
	net.Conn
	activity *Activity
	once     sync.Once
}

func (c *countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.activity.mu.Lock()
	c.activity.counts.Writes++
	c.activity.counts.Bytes += uint64(n)
	c.activity.mu.Unlock()
	return n, err
}

func (c *countedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.activity.mu.Lock()
		c.activity.counts.Closed++
		c.activity.counts.Live--
		c.activity.mu.Unlock()
	})
	return err
}

// TraceAcquireStart accounts connection acquisitions with their observation context.
func (a *Activity) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return a.count(ctx, func(c *OperationCounts) { c.Acquires++ })
}

// TraceAcquireEnd reports pool acquisition failures, including a closed pool.
func (a *Activity) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	if data.Err != nil {
		observeDatabase(ctx, data.Err)
	}
}
