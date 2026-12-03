//go:build integration

package connectors_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/agent"
	"github.com/kpenfound/hearsay/internal/connector/connectortest"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/connector/tracker"
	"github.com/kpenfound/hearsay/internal/connector/work"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/service/connectors"
)

type lostSourceResponse struct {
	inbox.Backend
	accept  atomic.Bool
	outcome atomic.Bool
}

func (b *lostSourceResponse) Append(ctx context.Context, req inbox.AppendRequest) (inbox.Receipt, error) {
	receipt, err := b.Backend.Append(ctx, req)
	if err == nil && b.accept.CompareAndSwap(true, false) {
		return inbox.Receipt{}, errors.New("lost local acceptance response")
	}
	return receipt, err
}

func (b *lostSourceResponse) RecordOutcome(ctx context.Context, req inbox.OutcomeRequest) error {
	if req.Outcome.Status == inbox.Committed && b.outcome.CompareAndSwap(true, false) {
		return errors.New("lost local completion after database commit")
	}
	return b.Backend.RecordOutcome(ctx, req)
}

func TestShippedPushSourcesRecoverThroughServiceWiring(t *testing.T) {
	people := []principal.Principal{{ID: "owner", Kind: principal.KindHuman}, {ID: "agent", Kind: principal.KindAgent, TokenEnv: "SOURCE_RECOVERY_TOKEN"}}
	t.Setenv("SOURCE_RECOVERY_TOKEN", "agent-token")
	t.Setenv("SOURCE_RECOVERY_TRACKER", "tracker-token")
	tests := []struct {
		name       string
		typ        string
		containers []string
		child      string
		settings   string
		secrets    map[string]string
		body       string
		token      string
		factory    func(string) connector.Factory
	}{
		{name: "agent", typ: agent.Type, containers: []string{"agent"}, token: "agent-token",
			body:    `{"on_behalf_of":"owner","session":"s","kind":"agent_session","phase":"start","started_at":"2026-09-23T17:00:00Z","time":"2026-09-23T17:00:00Z"}`,
			factory: func(string) connector.Factory { return agent.NewFactory(people, nil) }},
		{name: "tracker", child: `{"kind":"comment","project":"ENG","ticket":"42","id":"comment","body":"Inherited access","author":{"id":"owner"},"created_at":"2026-09-23T17:00:01Z","updated_at":"2026-09-23T17:00:01Z"}`, typ: tracker.Type, containers: []string{"ENG"}, token: "tracker-token",
			settings: `{"access":{"ENG":[{"kind":"public"}]},"ticket_acl":true}`, secrets: map[string]string{"token": "SOURCE_RECOVERY_TRACKER"},
			body:    `{"kind":"ticket","project":"ENG","id":"42","title":"Durable ticket","author":{"id":"owner"},"created_at":"2026-09-23T17:00:00Z","updated_at":"2026-09-23T17:00:00Z"}`,
			factory: func(string) connector.Factory { return tracker.Factory }},
		{name: "work", child: `{"kind":"workstream","project":"p","workstream":"w","name":"Inherited project","created_at":"2026-09-23T17:00:01Z"}`, typ: work.Type, containers: []string{"*"}, token: "agent-token",
			body:    `{"kind":"project","project":"p","name":"Durable project","created_at":"2026-09-23T17:00:00Z"}`,
			factory: func(source string) connector.Factory { return work.NewFactory(people, []string{source}, nil) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := dbtest.UniqueID()
			src := connector.SourceConfig{ID: source, Type: tt.typ, Containers: tt.containers, Settings: json.RawMessage(tt.settings), Secrets: tt.secrets}
			observer := &ingestionOperations{}
			poolConfig, err := pgxpool.ParseConfig(dbtest.URL(t))
			if err != nil {
				t.Fatal(err)
			}
			poolConfig.ConnConfig.Tracer = observer
			pool, err := pgxpool.NewWithConfig(t.Context(), poolConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 20, MaxPending: 20, MaxPayload: 1 << 16, OutcomeRetention: time.Hour}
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
			fault := &lostSourceResponse{Backend: store}
			fault.accept.Store(true)
			launch := func(backend inbox.Backend, admit bool) (string, func(), <-chan *ingress.Drainer) {
				t.Helper()
				reg := connector.NewRegistry()
				if err := reg.Register(tt.typ, tt.factory(source)); err != nil {
					t.Fatal(err)
				}
				ready := make(chan *ingress.Drainer, 1)
				deps := connectors.Deps{Pool: pool, Control: backend, Registry: reg}
				if admit {
					deps.RunIngestion = func(ctx context.Context, d *ingress.Drainer) error { ready <- d; <-ctx.Done(); return nil }
				}
				addr, stop := run(t, &config.Config{Repo: config.Repo{Sources: []connector.SourceConfig{src}, Principals: people}}, deps)
				return addr, func() {
					if err := stop(); err != nil {
						t.Error(err)
					}
				}, ready
			}
			addr, stop, _ := launch(fault, false)
			if code, _ := get(t, addr, "/healthz"); code != http.StatusOK {
				t.Fatalf("startup health = %d", code)
			}
			startupQueries := observer.queries.Load()
			startupConnections := observer.connections.Load()
			if startupQueries == 0 || startupConnections == 0 {
				t.Fatal("startup did not validate the schema")
			}
			post := func(token, body string) (int, string) {
				header := connectortest.Bearer(token)
				key := "source-request"
				if body == tt.child {
					key = "child"
				}
				header.Set("Idempotency-Key", key)
				return connectortest.Post(t, "http://"+addr+connector.HookPath(source), header, body)
			}
			if code, _ := post("wrong", tt.body); code != http.StatusUnauthorized {
				t.Fatalf("unauthorized = %d", code)
			}
			if code, _ := post(tt.token, `{"unknown":true}`); code != http.StatusBadRequest {
				t.Fatalf("invalid = %d", code)
			}
			if stats, err := store.Stats(t.Context()); err != nil || stats.Pending != 0 {
				t.Fatalf("refused requests = %+v, %v", stats, err)
			}
			if code, _ := post(tt.token, tt.body); code != http.StatusServiceUnavailable {
				t.Fatalf("lost acceptance response = %d", code)
			}
			code, body := post(tt.token, tt.body)
			var accepted push.Queued
			if err := json.Unmarshal([]byte(body), &accepted); err != nil || code != http.StatusAccepted || accepted.Status != "queued" {
				t.Fatalf("retry = %d %s, %v", code, body, err)
			}
			records, err := store.PendingThrough(t.Context(), accepted.Receipt.Sequence, 0, 128)
			if err != nil || len(records) != 1 {
				t.Fatalf("source acceptance = %+v, %v", records, err)
			}
			record := records[0]
			if err != nil || record.Outcome.Status != inbox.Pending {
				t.Fatalf("accepted record = %+v, %v", record, err)
			}
			wantCount := 1
			if tt.child != "" {
				if code, body := post(tt.token, tt.child); code != http.StatusAccepted {
					t.Fatalf("queued inherited record = %d %s", code, body)
				}
				wantCount++
			}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+connector.HookPath(source)+"/receipts/"+accepted.Receipt.ID, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+tt.token)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			var pending push.ReceiptStatus
			err = json.NewDecoder(resp.Body).Decode(&pending)
			_ = resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusOK || pending.Status != inbox.Pending || pending.Receipt.ID != accepted.Receipt.ID {
				t.Fatalf("pending receipt = %d %+v, %v", resp.StatusCode, pending, err)
			}

			if queries, connections := observer.queries.Load()-startupQueries, observer.connections.Load()-startupConnections; queries != 0 || connections != 0 {
				t.Fatalf("source acceptance woke Postgres: %d queries, %d connections", queries, connections)
			}
			cutoff, err := store.CaptureCutoff(t.Context(), "window")
			if err != nil {
				t.Fatal(err)
			}
			stop()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = open()
			fault = &lostSourceResponse{Backend: store}
			fault.outcome.Store(true)
			_, stop, ready := launch(fault, true)
			d := <-ready
			result, err := d.DrainThrough(t.Context(), cutoff, 0)
			if err == nil || result.Complete() {
				t.Fatalf("lost completion opened barrier: %+v, %v", result, err)
			}
			stop()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = open()
			_, stop, ready = launch(store, true)
			defer stop()
			d = <-ready
			result, err = d.DrainThrough(t.Context(), cutoff, 0)
			if err != nil || !result.Complete() {
				t.Fatalf("recovered replay = %+v, %v", result, err)
			}
			var count int
			if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM l0_events WHERE source=$1", source).Scan(&count); err != nil || count != wantCount {
				t.Fatalf("logical source effects = %d, %v; want %d", count, err, wantCount)
			}
			record, err = store.LookupReceipt(t.Context(), record.Owner, accepted.Receipt.ID)
			if err != nil || record.Outcome.Status != inbox.Committed {
				t.Fatalf("recovered receipt = %+v, %v", record.Outcome, err)
			}
		})
	}
}

func TestQueuedWorkPairPropagatesAccessInTheReplayTransaction(t *testing.T) {
	pool := dbtest.Pool(t)
	projects, records := dbtest.UniqueID(), dbtest.UniqueID()
	people := []principal.Principal{{ID: "human", Kind: principal.KindHuman}, {ID: "agent", Kind: principal.KindAgent, TokenEnv: "WORK_PAIR_TOKEN"}}
	t.Setenv("WORK_PAIR_TOKEN", "agent-token")
	settings, err := json.Marshal(work.Settings{Posters: []string{"*"}, OwnerOf: projects})
	if err != nil {
		t.Fatal(err)
	}
	sources := []connector.SourceConfig{
		{ID: projects, Type: work.Type, Containers: []string{"*"}, Settings: json.RawMessage(`{"attributors":["agent"]}`)},
		{ID: records, Type: work.Type, Containers: []string{"*"}, Settings: settings},
	}
	local, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 4 << 20, MaxPending: 50, MaxPayload: 1 << 20, OutcomeRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = local.Close() }()
	reg := connector.NewRegistry()
	if err := reg.Register(work.Type, work.NewFactory(people, []string{projects, records}, nil, work.WithSources(sources))); err != nil {
		t.Fatal(err)
	}
	ready := make(chan *ingress.Drainer, 1)
	sourceReady := make(chan func(context.Context, uint64) error, 1)
	addr, stop := run(t, &config.Config{Repo: config.Repo{Sources: sources, Principals: people}}, connectors.Deps{
		Pool: pool, Control: local, Registry: reg,
		RunIngestion: func(ctx context.Context, d *ingress.Drainer) error { ready <- d; <-ctx.Done(); return nil },
		RunSources: func(ctx context.Context, source func(context.Context, uint64) error) error {
			sourceReady <- source
			<-ctx.Done()
			return nil
		},
	})
	defer func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()
	var d *ingress.Drainer
	select {
	case d = <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("ingestion participant did not start")
	}
	var sourceWork func(context.Context, uint64) error
	select {
	case sourceWork = <-sourceReady:
	case <-time.After(10 * time.Second):
		t.Fatal("source participant did not start")
	}
	deliveries := []struct{ source, key, body string }{
		{projects, "project", `{"kind":"project","project":"p","name":"Project","created_at":"2026-09-23T17:00:00Z"}`},
		{records, "document", `{"kind":"document","project":"p","document":"d","name":"Document","body":"Owner record","created_at":"2026-09-23T17:00:01Z"}`},
		{projects, "access", `{"kind":"project","project":"p","name":"Project","author":"human","created_at":"2026-09-23T17:00:00Z","updated_at":"2026-09-23T17:00:02Z"}`},
	}
	for _, delivery := range deliveries {
		header := connectortest.Bearer("agent-token")
		header.Set("Idempotency-Key", delivery.key)
		if code, body := connectortest.Post(t, "http://"+addr+connector.HookPath(delivery.source), header, delivery.body); code != http.StatusAccepted {
			t.Fatalf("queued %s = %d %s", delivery.key, code, body)
		}
	}
	for _, source := range []string{projects, records} {
		if current, err := l0.New(pool).CurrentArtifacts(t.Context(), source); err != nil || len(current) != 0 {
			t.Fatalf("unadmitted work source = %+v, %v", current, err)
		}
	}
	cutoff, err := local.CaptureCutoff(t.Context(), "window")
	if err != nil {
		t.Fatal(err)
	}
	result, err := d.DrainThrough(t.Context(), cutoff, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("paired source replay = %+v, %v", result, err)
	}
	if err := sourceWork(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	root, held, err := l0.New(pool).CurrentArtifact(t.Context(), projects, "p")
	if err != nil || !held || len(root.ACL) != 2 {
		t.Fatalf("project access = %+v, %v, %v", root.ACL, held, err)
	}
	children, err := l0.New(pool).CurrentArtifacts(t.Context(), records)
	if err != nil || len(children) != 1 || !children[0].ACL.Equal(root.ACL) {
		t.Fatalf("owner record propagation = %+v, %v", children, err)
	}
	if stats, err := local.Stats(t.Context()); err != nil || stats.Pending != 0 {
		t.Fatalf("unconfirmed pair emissions = %+v, %v", stats, err)
	}
}
