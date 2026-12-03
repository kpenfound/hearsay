package dbtest

import (
	"context"
	"net"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Activity counts Postgres queries, connection attempts and wire writes for quiet-path tests.
type Activity struct {
	Queries     atomic.Int64
	Connections atomic.Int64
	Writes      atomic.Int64
}

// TraceQueryStart counts a query before it reaches Postgres.
func (a *Activity) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	a.Queries.Add(1)
	return ctx
}

// TraceQueryEnd satisfies pgx.QueryTracer.
func (*Activity) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TraceConnectStart counts pooled and dedicated connection attempts.
func (a *Activity) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	a.Connections.Add(1)
	return ctx
}

// TraceConnectEnd satisfies pgx.ConnectTracer.
func (*Activity) TraceConnectEnd(context.Context, pgx.TraceConnectEndData) {}

// Instrument attaches query/connection tracing and counts all socket writes,
// including pgconn health pings that bypass pgx query tracing.
func (a *Activity) Instrument(cfg *pgxpool.Config) {
	cfg.ConnConfig.Tracer = a
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &activityConn{Conn: conn, activity: a}, nil
	}
}

type activityConn struct {
	net.Conn
	activity *Activity
}

func (c *activityConn) Write(data []byte) (int, error) {
	c.activity.Writes.Add(1)
	return c.Conn.Write(data)
}

// Total counts observed activity without accessing Postgres.
func (a *Activity) Total() int64 { return a.Queries.Load() + a.Connections.Load() + a.Writes.Load() }
