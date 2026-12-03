//go:build integration

package api_test

import (
	"errors"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestAPIDeletionRetainsFenceAfterPostgresCommit(t *testing.T) {
	for _, transport := range []string{"http", "mcp"} {
		t.Run(transport, func(t *testing.T) {
			world := newDeleteWorld(t)
			id := world.stored(t, world.src, "kyle", "one", "owner", "private message")
			backend := controltest.Open(t)
			if err := world.calls.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			digest, err := world.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			args := map[string]any{"event_ids": []string{id}, "idempotency_id": "erase-" + world.src}
			world.deleted(t, transport == "mcp", who{human: "kyle", agent: "kern"}, args)
			pending, err := safety.Pending(t.Context())
			if err != nil || len(pending) != 1 || pending[0].Kind != authorization.Deletion {
				t.Fatalf("deletion fence = %+v, %v", pending, err)
			}
			if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("Postgres deletion alone restored serving: %v", err)
			}
			world.deleted(t, transport == "mcp", who{human: "kyle", agent: "kern"}, args)
			if _, err := safety.Mutate(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("ordinary replay bypassed deletion: %v", err)
			}
			evidence := []inbox.Change{{Namespace: "test.cleanup", Key: pending[0].ID, Data: []byte("verified empty local payloads")}}
			if err := safety.Complete(t.Context(), pending[0], evidence); err != nil {
				t.Fatal(err)
			}
			world.deleted(t, transport == "mcp", who{human: "kyle", agent: "kern"}, args)
		})
	}
}
