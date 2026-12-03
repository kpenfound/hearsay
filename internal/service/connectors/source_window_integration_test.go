//go:build integration

package connectors_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/connector/obsidian"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/service/connectors"
)

func TestVaultServiceCollectsAndRetractsOnlyDuringSourceAdmission(t *testing.T) {
	source := dbtest.UniqueID()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "Notes"), 0755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "Notes", "a.md")
	if err := os.WriteFile(file, []byte("durable note"), 0644); err != nil {
		t.Fatal(err)
	}
	settings, err := json.Marshal(obsidian.Settings{Root: root, Owner: connector.Identity{Source: "people", Kind: connector.IdentityUser, NativeID: "owner"}})
	if err != nil {
		t.Fatal(err)
	}
	src := connector.SourceConfig{ID: source, Type: obsidian.Type, Containers: []string{"Notes"}, Settings: settings}
	observer := &ingestionOperations{}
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
		store, err := inbox.Open(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	store := open()
	defer func() { _ = store.Close() }()
	type admitted struct {
		source func(context.Context, uint64) error
		drain  *ingress.Drainer
	}
	launch := func(backend inbox.Backend) (admitted, func()) {
		t.Helper()
		reg := connector.NewRegistry()
		if err := reg.Register(obsidian.Type, obsidian.Factory); err != nil {
			t.Fatal(err)
		}
		sourceReady := make(chan func(context.Context, uint64) error, 1)
		ingestReady := make(chan *ingress.Drainer, 1)
		beforeQueries, beforeConnections := observer.queries.Load(), observer.connections.Load()
		addr, stop := run(t, &config.Config{Repo: config.Repo{Sources: []connector.SourceConfig{src}}}, connectors.Deps{
			Pool: pool, Control: backend, Registry: reg,
			RunSources: func(ctx context.Context, source func(context.Context, uint64) error) error {
				sourceReady <- source
				<-ctx.Done()
				return nil
			},
			RunIngestion: func(ctx context.Context, d *ingress.Drainer) error { ingestReady <- d; <-ctx.Done(); return nil },
		})
		work := admitted{source: <-sourceReady, drain: <-ingestReady}
		if code, body := get(t, addr, "/healthz"); code != http.StatusOK {
			t.Fatalf("startup health = %d %s", code, body)
		}
		startupQueries, startupConnections := observer.queries.Load(), observer.connections.Load()
		if startupQueries <= beforeQueries || startupConnections == 0 {
			t.Fatal("startup did not validate the schema")
		}
		t.Logf("startup used %d queries, %d new connections", startupQueries-beforeQueries, startupConnections-beforeConnections)
		time.Sleep(50 * time.Millisecond)
		if _, err := backend.Stats(t.Context()); err != nil {
			t.Fatal(err)
		}
		if queries, connections := observer.queries.Load()-startupQueries, observer.connections.Load()-startupConnections; queries != 0 || connections != 0 {
			t.Fatalf("idle vault service used Postgres: %d queries, %d connections", queries, connections)
		}
		return work, func() {
			if err := stop(); err != nil {
				t.Error(err)
			}
		}
	}
	fault := &lostSourceResponse{Backend: store}
	fault.accept.Store(true)
	work, stop := launch(fault)
	admit := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		return work.source(ctx, 0)
	}
	if err := admit(); err == nil {
		t.Fatal("source admission ignored lost acceptance")
	}
	state, err := (connector.LocalCursors{Backend: store}).Load(t.Context(), source)
	if err != nil || state.Done {
		t.Fatalf("history advanced across failure = %+v, %v", state, err)
	}
	stop()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = open()
	work, stop = launch(store)
	cutoff, err := store.CaptureCutoff(t.Context(), "recovery")
	if err != nil {
		t.Fatal(err)
	}
	result, err := work.drain.DrainThrough(t.Context(), cutoff, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("accepted vault recovery = %+v, %v", result, err)
	}
	if err := admit(); err != nil {
		t.Fatal(err)
	}
	documents, err := l0.New(pool).Documents(t.Context(), source)
	if err != nil || len(documents) != 1 {
		t.Fatalf("collected vault = %+v, %v", documents, err)
	}
	state, err = (connector.LocalCursors{Backend: store}).Load(t.Context(), source)
	if err != nil || !state.Done {
		t.Fatalf("history checkpoint = %+v, %v", state, err)
	}
	beforeQueries, beforeConnections := observer.queries.Load(), observer.connections.Load()
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := store.Stats(t.Context()); err != nil {
		t.Fatal(err)
	}
	if queries, connections := observer.queries.Load()-beforeQueries, observer.connections.Load()-beforeConnections; queries != 0 || connections != 0 {
		t.Fatalf("filesystem change caused idle Postgres activity: %d queries, %d connections", queries, connections)
	}
	if err := admit(); err != nil {
		t.Fatal(err)
	}
	documents, err = l0.New(pool).Documents(t.Context(), source)
	if err != nil || len(documents) != 0 {
		t.Fatalf("admitted removal = %+v, %v", documents, err)
	}
	stop()
}
