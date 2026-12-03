package authorization_test

import (
	"errors"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestVerifiedCaptureLeavesLaterSecurityObligationsPending(t *testing.T) {
	for _, name := range []string{"ingestion", "resync", "deletion"} {
		t.Run(name, func(t *testing.T) {
			_, a := open(t)
			acceptSource(t, a, "captured", inbox.Committed)
			boundary := captureSettled(t, a, "window")
			switch name {
			case "ingestion":
				acceptSource(t, a, "later", inbox.Committed)
			case "resync":
				settleResync(t, a)
			case "deletion":
				if _, err := a.Begin(t.Context(), "delete", "*", authorization.Deletion); err != nil {
					t.Fatal(err)
				}
			}
			guard, err := a.VerificationGuard(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "verified-acls", Key: "window", CheckOnly: true}}
			if err := a.CompleteSources(t.Context(), boundary, guard, proof, 0); err != nil {
				t.Fatal(err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 1 || pending[0].ID == boundary.Sources[0].Fence.ID {
				t.Fatalf("captured completion changed later obligation: %+v, %v", pending, err)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("captured completion authorized later unproven state: %v", err)
			}
		})
	}
}
