package api_test

import (
	"testing"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func trustedCalls(t testing.TB, db api.DB, repo config.Repo, embedder l1.Embedder) (*api.Calls, error) {
	t.Helper()
	calls, err := api.NewCalls(db, repo, embedder)
	if err != nil {
		return nil, err
	}
	if err := calls.WithAuthorization(t.Context(), controltest.Open(t)); err != nil {
		return nil, err
	}
	return calls, nil
}
