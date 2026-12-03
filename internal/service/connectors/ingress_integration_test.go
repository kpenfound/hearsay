//go:build integration

package connectors_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/connectortest"
	"github.com/kpenfound/hearsay/internal/connector/conversation"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/service/connectors"
)

type ingestionOperations struct {
	queries     atomic.Int64
	connections atomic.Int64
}

func (o *ingestionOperations) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	o.queries.Add(1)
	return ctx
}
func (*ingestionOperations) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (o *ingestionOperations) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	o.connections.Add(1)
	return ctx
}
func (*ingestionOperations) TraceConnectEnd(context.Context, pgx.TraceConnectEndData) {}

func TestConversationServiceAcceptsLocallyAndReplaysOnlyAdmittedCutoff(t *testing.T) {
	ctx := t.Context()
	source := dbtest.UniqueID()
	observer := &ingestionOperations{}
	poolConfig, err := pgxpool.ParseConfig(dbtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	poolConfig.ConnConfig.Tracer = observer
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	backend, err := inbox.Open(ctx, inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 20, MaxPending: 10, MaxPayload: 1 << 16, OutcomeRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	src := connector.SourceConfig{ID: source, Type: conversation.Type, Containers: []string{"owner"}, Settings: json.RawMessage(`{"owner":"owner","agents":["agent"]}`)}
	people := []principal.Principal{
		{ID: "owner", Kind: principal.KindHuman, Identities: []principal.Identity{{Source: source, NativeID: "owner"}}},
		{ID: "agent", Kind: principal.KindAgent, TokenEnv: "AGENT_TOKEN", Identities: []principal.Identity{{Source: source, NativeID: "agent"}}},
	}
	registry := connector.NewRegistry()
	if err := registry.Register(conversation.Type, conversation.NewFactory(people, func(string) (string, bool) { return "agent-token", true })); err != nil {
		t.Fatal(err)
	}
	admissions := make(chan uint64)
	type replayResult struct {
		result ingress.DrainResult
		err    error
	}
	results := make(chan replayResult, 1)
	addr, stop := run(t, &config.Config{Repo: config.Repo{Sources: []connector.SourceConfig{src}, Principals: people}}, connectors.Deps{
		Pool: pool, Control: backend, Registry: registry, Cursors: connector.NewMemoryCursors(),
		RunIngestion: func(ctx context.Context, drainer *ingress.Drainer) error {
			for {
				select {
				case <-ctx.Done():
					return nil
				case cutoff := <-admissions:
					result, err := drainer.DrainThrough(ctx, cutoff, 0)
					results <- replayResult{result, err}
				}
			}
		},
	})
	defer func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()
	if code, body := get(t, addr, "/healthz"); code != http.StatusOK {
		t.Fatalf("startup health = %d %s", code, body)
	}
	startupQueries, startupConnections := observer.queries.Load(), observer.connections.Load()
	if startupQueries == 0 || startupConnections == 0 {
		t.Fatal("startup did not validate the schema")
	}
	post := func(key string) conversation.Accepted {
		t.Helper()
		code, raw := connectortest.PostWithToken(t, "http://"+addr+connector.HookPath(source), "agent-token",
			`{"owner":"owner","conversation":"c","exchange":"`+key+`","role":"owner","time":"2026-11-02T09:00:00Z","text":"durable message"}`)
		var accepted conversation.Accepted
		if err := json.Unmarshal([]byte(raw), &accepted); err != nil || code != http.StatusAccepted || accepted.Status != conversation.Queued || accepted.Receipt == nil {
			t.Fatalf("POST = %d %s, %v", code, raw, err)
		}
		return accepted
	}
	first := post("one")
	cutoff, err := backend.CaptureCutoff(ctx, "window")
	if err != nil {
		t.Fatal(err)
	}
	later := post("later")
	lookup := func(receipt *inbox.Receipt) conversation.ReceiptStatus {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+connector.HookPath(source)+"/receipts/"+receipt.ID, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer agent-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var status conversation.ReceiptStatus
		if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("receipt lookup = %d", resp.StatusCode)
		}
		return status
	}
	if got := lookup(first.Receipt); got.Status != inbox.Pending {
		t.Fatalf("before admission = %+v", got)
	}
	if observer.queries.Load() != startupQueries || observer.connections.Load() != startupConnections {
		t.Fatalf("acceptance and pending lookup used Postgres: queries=%d connections=%d", observer.queries.Load()-startupQueries, observer.connections.Load()-startupConnections)
	}
	select {
	case admissions <- cutoff:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var replay replayResult
	select {
	case replay = <-results:
	case <-time.After(10 * time.Second):
		t.Fatal("admitted replay did not finish")
	}
	if replay.err != nil || !replay.result.Complete() || replay.result.Committed != 1 {
		t.Fatalf("admitted replay = %+v, %v", replay.result, replay.err)
	}
	if observer.queries.Load() <= startupQueries {
		t.Fatal("admitted replay did not exercise Postgres")
	}
	before := observer.queries.Load()
	if got := lookup(first.Receipt); got.Status != inbox.Committed || got.Code != "stored" || !strings.HasPrefix(got.EventID, "evt:"+source+":") {
		t.Fatalf("committed receipt = %+v", got)
	}
	if got := lookup(later.Receipt); got.Status != inbox.Pending {
		t.Fatalf("receipt above cutoff = %+v", got)
	}
	if observer.queries.Load() != before {
		t.Fatal("receipt lookup queried Postgres")
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM l0_events WHERE source=$1", source).Scan(&count); err != nil || count != 1 {
		t.Fatalf("stored events = %d, %v; want one through cutoff", count, err)
	}
}
