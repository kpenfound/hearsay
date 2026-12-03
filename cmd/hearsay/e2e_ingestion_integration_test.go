//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
)

func (r *e2eRun) ingestion(dir, database string) *ingress.Drainer {
	t := r.t
	t.Helper()
	repo, err := config.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := control.NewClient("http://"+r.controlAddr, "e2e-private-service-credential-32bytes", control.Identity{Deployment: "e2e", ConfigDigest: repo.Digest})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Connect(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	runtime, err := connector.NewRuntime(t.Context(), connector.RuntimeOptions{
		Sources: repo.Sources, Registry: connectorRegistry(repo.Principals, repo.Sources),
		Sink: l0.New(pool), Windowed: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := runtime.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	writer := &ingress.PostgresWriter{Pool: pool, Replay: func(ctx context.Context, tx pgx.Tx, _ string, env ingress.Envelope) (inbox.Outcome, error) {
		return runtime.ReplayAccepted(ctx, l0.New(tx), env.Source, env.Caller, env.Payload)
	}}
	digest, err := repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	safety := authorization.Authority{Backend: backend, Digest: digest}.WithSources(repo.Sources)
	return &ingress.Drainer{Backend: backend, Writer: writer, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
}

func (r *e2eRun) drain(drainer *ingress.Drainer, window string) {
	r.t.Helper()
	cutoff, err := drainer.Backend.CaptureCutoff(r.t.Context(), window)
	if err != nil {
		r.t.Fatal(err)
	}
	if result, err := drainer.DrainThrough(r.t.Context(), cutoff, 0); err != nil || !result.Complete() {
		r.t.Fatalf("explicit ingestion drain = %+v, %v", result, err)
	}
}

func (r *e2eRun) receipt(source, id string) push.ReceiptStatus {
	r.t.Helper()
	req, err := http.NewRequestWithContext(r.t.Context(), http.MethodGet, "http://"+r.hooks+"/hooks/"+source+"/receipts/"+id, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+r.tokens["osmia"])
	code, raw := r.do(req)
	var status push.ReceiptStatus
	if err := json.Unmarshal([]byte(raw), &status); err != nil || code != http.StatusOK || status.Receipt.ID != id {
		r.t.Fatalf("GET /hooks/%s/receipts/%s = %d %s, %v", source, id, code, raw, err)
	}
	return status
}
