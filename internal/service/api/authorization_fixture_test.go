package api_test

import (
	"sync"
	"testing"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/service/api"
)

type auditFixture struct {
	backend inbox.Backend
	repo    config.Repo
}

var auditFixtures sync.Map

func trustedCalls(t testing.TB, db api.DB, repo config.Repo, embedder l1.Embedder) (*api.Calls, error) {
	t.Helper()
	calls, err := api.NewCalls(db, repo, embedder)
	if err != nil {
		return nil, err
	}
	backend := controltest.Open(t)
	if err := calls.WithAuthorization(t.Context(), backend); err != nil {
		return nil, err
	}
	auditFixtures.Store(calls, auditFixture{backend: backend, repo: repo})
	t.Cleanup(func() { auditFixtures.Delete(calls) })
	return calls, nil
}
