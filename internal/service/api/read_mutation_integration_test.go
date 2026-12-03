//go:build integration

package api_test

import (
	"bytes"
	"testing"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func TestSynchronousDecisionInvalidatesOtherAPIReadProjections(t *testing.T) {
	d := newDecideWorld(t, config.Authority{})
	value, _ := auditFixtures.Load(d.calls)
	fixture := value.(auditFixture)
	peer, err := api.NewCalls(d.pool, d.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.WithAuthorization(t.Context(), fixture.backend); err != nil {
		t.Fatal(err)
	}
	if err := peer.EnableReadProjections(t.Context()); err != nil {
		t.Fatal(err)
	}
	args := mustJSON(t, map[string]any{"scope": d.scope})
	before, err := peer.Call(t.Context(), kyle, "get_bundle", args)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Call(t.Context(), kyle, "get_bundle", args); err != nil {
		t.Fatal(err)
	}
	if peer.ReadProjectionStatus().Hits != 1 {
		t.Fatal("peer read was not warm")
	}
	d.decided(t, false, kyleOnly, ratifyArgs("invalidate-peer", d.second.ID))
	after, err := peer.Call(t.Context(), kyle, "get_bundle", args)
	if err != nil || bytes.Equal(before, after) || !bytes.Contains(after, []byte("ratified")) {
		t.Fatalf("synchronous decision retained another API's stale bundle: %s, %v", after, err)
	}
	if peer.ReadProjectionStatus().Misses != 2 {
		t.Fatal("explicit mutation reused old read proof")
	}
}
