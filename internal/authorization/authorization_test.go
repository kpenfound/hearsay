package authorization_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

const token = "test-private-authorization-credential"

func options(dir string) inbox.Options {
	return inbox.Options{Directory: dir, Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
}

func open(t *testing.T) (*inbox.Store, authorization.Authority) {
	t.Helper()
	store, err := inbox.Open(t.Context(), options(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	a := authorization.Authority{Backend: store, Digest: "digest"}
	if err := a.Initialize(t.Context()); err != nil {
		t.Fatal(err)
	}
	return store, a
}

func private(t *testing.T, store inbox.Backend) (*httptest.Server, authorization.Authority) {
	t.Helper()
	handler, err := control.NewHandler(control.ServerOptions{Backend: store, Identity: control.Identity{Deployment: "test", ConfigDigest: "digest"}, Credentials: map[string]control.Access{token: {Service: true}}, MaxRequestBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := control.NewClient(server.URL, token, control.Identity{Deployment: "test", ConfigDigest: "digest"})
	if err != nil {
		t.Fatal(err)
	}
	return server, authorization.Authority{Backend: client, Digest: "digest"}
}

func TestSecurityChangeWaitsForTransmissionAndInvalidatesOldAuthority(t *testing.T) {
	for _, kind := range []authorization.Kind{authorization.Resync, authorization.Deletion, authorization.Policy} {
		t.Run(string(kind), func(t *testing.T) {
			store, owner := open(t)
			_, reader := private(t, store)
			stamp, err := reader.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			subscription, stop := reader.Observe(t.Context(), stamp)
			defer stop()
			permit, err := reader.Publish(t.Context(), stamp)
			if err != nil {
				t.Fatal(err)
			}
			changed := make(chan error, 1)
			go func() { _, err := owner.Begin(t.Context(), "revoke", "container", kind); changed <- err }()
			select {
			case <-subscription.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("active subscription survived invalidation")
			}
			select {
			case err := <-changed:
				t.Fatalf("revocation became effective during transmission: %v", err)
			default:
			}
			if _, err := reader.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("fallback admitted during security fence: %v", err)
			}
			if _, err := reader.Publish(t.Context(), stamp); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("superseded response admitted: %v", err)
			}
			if err := permit.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-changed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("finished transmission did not unblock revocation")
			}
			fences, err := owner.Pending(t.Context())
			if err != nil || len(fences) != 1 {
				t.Fatalf("pending = %+v, %v", fences, err)
			}
			if err := owner.Complete(t.Context(), fences[0], nil); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("completion without proof = %v", err)
			}
			evidence := []inbox.Change{{Namespace: "verified", Key: "cleanup", Data: []byte("committed")}}
			if err := owner.Complete(t.Context(), fences[0], evidence); err != nil {
				t.Fatal(err)
			}
			fresh, err := reader.Snapshot(t.Context())
			if err != nil || fresh == stamp {
				t.Fatalf("caught up stamp = %+v, %v", fresh, err)
			}
			if _, err := reader.Publish(t.Context(), stamp); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("old stamp survived completion: %v", err)
			}
			if _, err := owner.Begin(t.Context(), "revoke", "container", kind); !errors.Is(err, inbox.ErrFenced) {
				t.Fatalf("completed fence identity reused: %v", err)
			}
		})
	}
}

func TestTrustRefusalsAndMissedInvalidations(t *testing.T) {
	for _, name := range []string{"missing trust", "configuration mismatch", "disconnected client", "missed notification"} {
		t.Run(name, func(t *testing.T) {
			store, owner := open(t)
			server, reader := private(t, store)
			stamp, err := reader.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			switch name {
			case "missing trust":
				reader.Backend = nil
			case "configuration mismatch":
				reader.Digest = "another-configuration"
			case "disconnected client":
				server.Close()
			case "missed notification":
				if _, err := owner.Begin(t.Context(), "missed", "container", authorization.Resync); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := reader.Snapshot(t.Context()); err == nil {
				t.Fatal("untrusted authoritative fallback admitted")
			}
			if _, err := reader.Publish(t.Context(), stamp); err == nil {
				t.Fatal("untrusted response admitted")
			}
		})
	}
}

func TestRestartRetainsInterruptedRevocationAndReservations(t *testing.T) {
	for _, name := range []string{"pending deletion", "lost participant"} {
		t.Run(name, func(t *testing.T) {
			opts := options(t.TempDir())
			store, err := inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			a := authorization.Authority{Backend: store, Digest: "digest"}
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			stamp, err := a.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if name == "lost participant" {
				if _, err := a.Publish(t.Context(), stamp); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				if _, err := a.Begin(ctx, "deletion", "container", authorization.Deletion); err == nil {
					t.Fatal("canceled mutation became effective")
				}
			} else if _, err := a.Begin(t.Context(), "deletion", "container", authorization.Deletion); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			a.Backend = store
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			if name == "lost participant" {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				if _, err := a.Begin(ctx, "deletion", "container", authorization.Deletion); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("lost participant expired into safety: %v", err)
				}
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("restart authorized stale content: %v", err)
			}
		})
	}
}
