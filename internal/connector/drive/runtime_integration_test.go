//go:build integration

package drive_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/connectortest"
	"github.com/kpenfound/hearsay/internal/connector/drive"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
)

type sourceOperations struct {
	queries     atomic.Int64
	connections atomic.Int64
}

func (o *sourceOperations) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	o.queries.Add(1)
	return ctx
}
func (*sourceOperations) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (o *sourceOperations) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	o.connections.Add(1)
	return ctx
}
func (*sourceOperations) TraceConnectEnd(context.Context, pgx.TraceConnectEndData) {}

type driveFault struct {
	inbox.Backend
	mode string
	once atomic.Bool
}

func (b *driveFault) Append(ctx context.Context, req inbox.AppendRequest) (inbox.Receipt, error) {
	r, err := b.Backend.Append(ctx, req)
	if err == nil && b.mode == "acceptance" && b.once.CompareAndSwap(false, true) {
		return inbox.Receipt{}, errors.New("lost acceptance response")
	}
	return r, err
}
func (b *driveFault) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	if b.mode == "checkpoint" && b.once.CompareAndSwap(false, true) {
		return inbox.BatchResult{}, errors.New("checkpoint write refused")
	}
	return b.Backend.Accept(ctx, batch)
}

func TestDriveRuntimeAdmitsAuthorityAndRecoversItsLiveCursor(t *testing.T) {
	for _, mode := range []string{"acceptance", "checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			f := &liveFixture{files: map[string]liveFile{"doc": {Folder: "docs", Head: "r1", Text: "durable source", Public: true}}, changes: map[string][]string{"s0": {}}, start: "s0"}
			server := httptest.NewServer(http.HandlerFunc(f.serve))
			defer server.Close()
			src := source(t, server.URL)
			src.ID = dbtest.UniqueID()
			observer := &sourceOperations{}
			pc, err := pgxpool.ParseConfig(dbtest.URL(t))
			if err != nil {
				t.Fatal(err)
			}
			pc.ConnConfig.Tracer = observer
			pool, err := pgxpool.NewWithConfig(t.Context(), pc)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 4 << 20, MaxPending: 50, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			open := func() *inbox.Store {
				t.Helper()
				s, err := inbox.Open(t.Context(), opts)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			store := open()
			defer func() { _ = store.Close() }()
			fault := &driveFault{Backend: store, mode: mode}
			build := func(backend inbox.Backend) (*connector.Runtime, func()) {
				return connectortest.Run(t, drive.Type, drive.Factory, src, func(v string) (string, bool) { return v, true }, func(o *connector.RuntimeOptions) {
					o.Sink = l0.New(pool)
					o.Cursors = connector.LocalCursors{Backend: backend}
					o.Resyncs = connector.LocalResyncs{Backend: backend}
					o.Acceptance = ingress.Factory(backend, nil)
					o.Windowed = true
				})
			}
			rt, stop := build(fault)
			if observer.queries.Load() != 0 || observer.connections.Load() != 0 {
				t.Fatal("initialization accessed Postgres")
			}
			writer := &ingress.PostgresWriter{Pool: pool}
			if err := rt.RunSources(t.Context(), ingress.AdmittedFactory(fault, nil, writer, nil, 0)); err == nil {
				t.Fatal("source work ignored injected failure")
			}
			sum := sha256.Sum256([]byte(src.ID))
			key := fmt.Sprintf("live-%x", sum[:16])
			cursor, err := (connector.LocalCursors{Backend: store}).Load(t.Context(), key)
			if err != nil || cursor.Cursor != "" {
				t.Fatalf("cursor advanced across failure: %+v, %v", cursor, err)
			}
			stop()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = open()
			rt, stop = build(store)
			defer stop()
			if err := rt.RunSources(t.Context(), ingress.AdmittedFactory(store, nil, writer, nil, 0)); err != nil {
				t.Fatal(err)
			}
			cursor, err = (connector.LocalCursors{Backend: store}).Load(t.Context(), key)
			if err != nil || cursor.Cursor != "s0" {
				t.Fatalf("recovered cursor = %+v, %v", cursor, err)
			}
			current, err := l0.New(pool).CurrentArtifacts(t.Context(), src.ID)
			if err != nil || len(current) != 1 || current[0].Payload.Artifact != "doc" {
				t.Fatalf("recovered source = %+v, %v", current, err)
			}
			stats, err := store.Stats(t.Context())
			if err != nil || stats.Pending != 0 {
				t.Fatalf("source work left unconfirmed emissions: %+v, %v", stats, err)
			}
		})
	}
}
