//go:build integration

package api_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/audit"
	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func admitAudits(t *testing.T, calls *api.Calls, pool *pgxpool.Pool) {
	t.Helper()
	value, ok := auditFixtures.Load(calls)
	if !ok {
		t.Fatal("missing audit fixture")
	}
	f := value.(auditFixture)
	digest, err := f.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	cutoff, err := f.backend.CaptureCutoff(t.Context(), "audits-"+t.Name()+"-"+dbtest.UniqueID())
	if err != nil {
		t.Fatal(err)
	}
	result, err := audit.Drainer(f.backend, pool, authorization.Authority{Backend: f.backend, Digest: digest}).DrainThrough(t.Context(), cutoff, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("admitted audit replay = %+v, %v", result, err)
	}
}
