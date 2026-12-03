package connectors_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func fixtureControl(t *testing.T, cfg *config.Config, backend inbox.Backend, pool *pgxpool.Pool, sink connector.Sink) inbox.Backend {
	t.Helper()
	if backend == nil {
		backend = controltest.Open(t)
	}
	digest, err := cfg.Repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	authority := authorization.Authority{Backend: backend, Digest: digest}.WithSources(cfg.Repo.Sources)
	if err := authority.Initialize(t.Context()); err != nil {
		t.Fatal(err)
	}
	var writer ingress.Writer = fixtureWriter{sink: sink}
	if pool != nil {
		writer = &ingress.PostgresWriter{Pool: pool}
	}
	return fixtureReplay{Backend: backend, authority: authority, writer: writer}
}

type fixtureReplay struct {
	inbox.Backend
	authority authorization.Authority
	writer    ingress.Writer
}

func (f fixtureReplay) Append(ctx context.Context, request inbox.AppendRequest) (inbox.Receipt, error) {
	receipt, err := f.Backend.Append(ctx, request)
	if err != nil {
		return inbox.Receipt{}, err
	}
	record, err := f.LookupReceipt(ctx, request.Owner, receipt.ID)
	if err != nil {
		return inbox.Receipt{}, err
	}
	err = f.authority.ReplayGuard(ctx, record, func(ctx context.Context) error {
		outcome, err := f.writer.Commit(ctx, record)
		if err != nil {
			return err
		}
		return f.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: outcome})
	})
	return receipt, err
}

type fixtureWriter struct{ sink connector.Sink }

func (w fixtureWriter) Commit(ctx context.Context, record inbox.Record) (inbox.Outcome, error) {
	env, err := ingress.Decode(record)
	if err != nil {
		return inbox.Outcome{}, err
	}
	var event connector.Event
	if err := json.Unmarshal(env.Payload, &event); err != nil {
		return inbox.Outcome{}, err
	}
	if err := w.sink.Emit(ctx, event); err != nil {
		return inbox.Outcome{}, err
	}
	return inbox.Outcome{Status: inbox.Committed, Code: "stored"}, nil
}
