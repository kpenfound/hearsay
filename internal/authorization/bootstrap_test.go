package authorization_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestRetainedSecurityWorkIsFencedBeforeServingInitialization(t *testing.T) {
	for _, name := range []string{"queued ACL", "queued deletion", "owed resync", "unknown envelope"} {
		t.Run(name, func(t *testing.T) {
			backend, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			if name == "owed resync" {
				if err := (connector.LocalResyncs{Backend: backend}).Owe(t.Context(), "source", "private"); err != nil {
					t.Fatal(err)
				}
			} else {
				payload := json.RawMessage(`{"kind":"ticket","acl":[{"kind":"identity","native_id":"owner"}]}`)
				if name == "queued deletion" {
					payload = json.RawMessage(`{"kind":"ticket","deleted":true}`)
				}
				raw, err := json.Marshal(ingress.Envelope{Source: "source", Caller: "sender", Payload: payload})
				if err != nil {
					t.Fatal(err)
				}
				if name == "unknown envelope" {
					raw = []byte("{}")
				}
				if _, err := backend.Append(t.Context(), inbox.AppendRequest{Kind: "ingest.tracker", Identity: "before-upgrade", Owner: ingress.Owner("source", "sender"), Payload: raw}); err != nil {
					t.Fatal(err)
				}
			}
			safety := authorization.Authority{Backend: backend, Digest: "digest"}.WithSources([]connector.SourceConfig{{ID: "source"}})
			initialized := safety.Initialize(t.Context())
			if name == "unknown envelope" {
				if initialized == nil {
					t.Fatal("uninterpretable retained work authorized startup")
				}
			} else if initialized != nil {
				t.Fatal(initialized)
			}
			if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("retained security work granted serving trust: %v", err)
			}
			pending, err := safety.Pending(t.Context())
			if err != nil || len(pending) == 0 {
				t.Fatalf("missing catch-up fence: %+v, %v", pending, err)
			}
			if name == "queued deletion" && pending[0].Kind != authorization.Deletion {
				t.Fatalf("deletion became ordinary content freshness: %+v", pending)
			}
			if err := safety.Initialize(t.Context()); name != "unknown envelope" && err != nil {
				t.Fatalf("restart catch-up = %v", err)
			}
		})
	}
}
