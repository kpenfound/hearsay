//go:build integration

package github_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/github"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
)

func TestQueuedWebhookAndVisibilityDebtSurviveRuntimeRestart(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), dbtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	gh := newFakeGitHub(t)
	src := newSource(t, gh, dbtest.UniqueID(), nil)
	opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 16 << 20, MaxPending: 1000, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
	open := func() *inbox.Store {
		t.Helper()
		local, err := inbox.Open(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}
		return local
	}
	local := open()
	defer func() { _ = local.Close() }()
	build := func() *connector.Runtime {
		t.Helper()
		reg := connector.NewRegistry()
		if err := reg.Register(github.Type, github.Factory); err != nil {
			t.Fatal(err)
		}
		rt, err := connector.NewRuntime(t.Context(), connector.RuntimeOptions{
			Sources: []connector.SourceConfig{src}, Registry: reg, Sink: l0.New(pool),
			Acceptance: ingress.Factory(local, nil), Windowed: true,
			Resyncs: connector.LocalResyncs{Backend: local}, Exposure: l0.New(pool),
			Lookup: func(v string) (string, bool) { return v, true },
		})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}
	rt := build()
	deliverQueued := func(event, file, secret string) *httptest.ResponseRecorder {
		t.Helper()
		body := hook(t, file)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, connector.HookPath(src.ID), bytes.NewReader(body))
		req.Header.Set("X-GitHub-Event", event)
		req.Header.Set("X-GitHub-Delivery", file)
		req.Header.Set("X-Hub-Signature-256", sign(secret, body))
		resp := httptest.NewRecorder()
		rt.Handler().ServeHTTP(resp, req)
		return resp
	}
	if resp := deliverQueued("issues", "issues.edited", "wrong"); resp.Code != http.StatusUnauthorized {
		t.Fatalf("invalid signature = %d", resp.Code)
	}
	var accepted push.Queued
	for range 2 {
		resp := deliverQueued("issues", "issues.edited", hookSecret)
		var got push.Queued
		if err := json.Unmarshal(resp.Body.Bytes(), &got); err != nil || resp.Code != http.StatusAccepted || got.Status != "queued" {
			t.Fatalf("queued webhook = %d %s, %v", resp.Code, resp.Body, err)
		}
		if accepted.Receipt.ID != "" && accepted.Receipt != got.Receipt {
			t.Fatalf("redelivery changed receipt: %+v, %+v", accepted, got)
		}
		accepted = got
	}
	gh.private.Store(true)
	if resp := deliverQueued("repository", "repository.privatized", hookSecret); resp.Code != http.StatusAccepted {
		t.Fatalf("visibility acceptance = %d %s", resp.Code, resp.Body)
	}
	if pool.Stat().TotalConns() != 0 {
		t.Fatal("webhook acceptance or exposure discovery opened Postgres")
	}
	if stats, err := local.Stats(t.Context()); err != nil || stats.Pending != 2 {
		t.Fatalf("accepted deliveries = %+v, %v", stats, err)
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	local = open()
	rt = build()
	defer func() { _ = rt.Close(t.Context()) }()
	debt, err := (connector.LocalResyncs{Backend: local}).Resyncs(t.Context(), src.ID)
	if err != nil || len(debt) != 1 || !debt[0].Owed {
		t.Fatalf("recovered visibility obligation = %+v, %v", debt, err)
	}
	cutoff, err := local.CaptureCutoff(t.Context(), "window")
	if err != nil {
		t.Fatal(err)
	}
	writer := &ingress.PostgresWriter{Pool: pool, Replay: func(ctx context.Context, tx pgx.Tx, _ string, env ingress.Envelope) (inbox.Outcome, error) {
		return rt.ReplayAccepted(ctx, l0.New(tx), env.Source, env.Caller, env.Payload)
	}}
	d := &ingress.Drainer{Backend: local, Writer: writer}
	result, err := d.DrainThrough(t.Context(), cutoff, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("recovered delivery replay = %+v, %v", result, err)
	}
	if err := rt.RunSources(t.Context(), ingress.AdmittedFactory(local, nil, writer, nil, 0)); err != nil {
		t.Fatal(err)
	}
	debt, err = (connector.LocalResyncs{Backend: local}).Resyncs(t.Context(), src.ID)
	if err != nil || len(debt) != 1 || debt[0].Owed || debt[0].Generation != 1 {
		t.Fatalf("completed visibility obligation = %+v, %v", debt, err)
	}
	exposed, err := l0.New(pool).Exposed(t.Context(), src.ID)
	if err != nil || len(exposed) != 0 {
		t.Fatalf("resynced exposure = %+v, %v", exposed, err)
	}
	record, err := local.LookupReceipt(t.Context(), ingress.Owner(src.ID, "webhook"), accepted.Receipt.ID)
	if err != nil || record.Outcome.Status != inbox.Committed {
		t.Fatalf("recovered webhook receipt = %+v, %v", record.Outcome, err)
	}
}
