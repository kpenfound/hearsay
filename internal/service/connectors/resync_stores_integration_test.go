//go:build integration

package connectors_test

import (
	"context"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service/connectors"
)

func TestTheServiceGivesTheRuntimeItsResyncStores(t *testing.T) {
	src := source("fake-resync")
	conn := &resyncing{Fake: connector.NewFake(src)}
	resyncs := connector.NewMemoryResyncs()
	cfg := &config.Config{Repo: config.Repo{Sources: []connector.SourceConfig{src}}}
	_, stop := run(t, cfg, connectors.Deps{
		Pool: dbtest.Pool(t),
		RunSources: func(ctx context.Context, run func(context.Context, uint64) error) error {
			if err := run(ctx, 0); err != nil {
				return err
			}
			<-ctx.Done()
			return nil
		},
		Registry: fakeRegistry(t, map[string]connector.Connector{src.ID: conn}),
		Sink:     &connector.Recorder{},
		Cursors:  connector.NewMemoryCursors(),
		Resyncs:  resyncs,
		Exposure: exposed{},
	})
	poll.Until(t, "the re-sync the check owed", func() bool {
		r := resyncs.Get(src.ID, "C123")
		return r.Generation > 0 && !r.Owed
	})
	if err := stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

type exposed struct{}

func (exposed) Exposed(context.Context, string) ([]connector.Exposure, error) {
	return []connector.Exposure{{Container: "C123", LastPublic: time.Now()}}, nil
}
