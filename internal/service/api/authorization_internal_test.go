//go:build integration

package api

import (
	"testing"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/l1"
)

func trustedLocalCalls(t testing.TB, db DB, repo config.Repo, embedder l1.Embedder) (*Calls, error) {
	t.Helper()
	calls, err := NewCalls(db, repo, embedder)
	if err != nil {
		return nil, err
	}
	if err := calls.WithAuthorization(t.Context(), controltest.Open(t)); err != nil {
		return nil, err
	}
	return calls, nil
}
