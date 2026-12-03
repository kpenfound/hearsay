package connectors_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/connectortest"
	"github.com/kpenfound/hearsay/internal/connector/github"
	"github.com/kpenfound/hearsay/internal/connector/tracker"
	"github.com/kpenfound/hearsay/internal/connector/work"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/service/connectors"
)

func TestSourceSecurityChangesFenceBeforeQueuedAcknowledgement(t *testing.T) {
	people := []principal.Principal{{ID: "owner", Kind: principal.KindHuman}, {ID: "agent", Kind: principal.KindAgent, TokenEnv: "AUTH_SOURCE_AGENT"}}
	t.Setenv("AUTH_SOURCE_AGENT", "source-agent-token")
	t.Setenv("AUTH_SOURCE_TRACKER", "source-tracker-token")
	cases := []struct {
		name, typ, body, settings, token string
		deleted                          bool
	}{
		{name: "tracker ACL", typ: tracker.Type, settings: `{"access":{"ENG":[{"kind":"public"}]},"ticket_acl":true}`, token: "source-tracker-token", body: `{"kind":"ticket","project":"ENG","id":"42","title":"Private ticket","author":{"id":"owner"},"created_at":"2026-09-23T17:00:00Z","updated_at":"2026-09-23T17:01:00Z","acl":[{"kind":"identity","native_id":"owner"}]}`},
		{name: "tracker deletion", typ: tracker.Type, settings: `{"access":{"ENG":[{"kind":"public"}]}}`, token: "source-tracker-token", body: `{"kind":"ticket","project":"ENG","id":"42","deleted":true}`, deleted: true},
		{name: "work deletion", typ: work.Type, token: "source-agent-token", body: `{"kind":"project","project":"ENG","deleted":true}`, deleted: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := connector.SourceConfig{ID: "source", Type: tc.typ, Containers: []string{"ENG"}, Settings: json.RawMessage(tc.settings)}
			registry := connector.NewRegistry()
			factory := tracker.Factory
			if tc.typ == work.Type {
				source.Containers = []string{"*"}
				factory = work.NewFactory(people, []string{source.ID}, nil)
			} else {
				source.Secrets = map[string]string{"token": "AUTH_SOURCE_TRACKER"}
			}
			if err := registry.Register(tc.typ, factory); err != nil {
				t.Fatal(err)
			}
			repo := config.Repo{Sources: []connector.SourceConfig{source}, Principals: people}
			backend := controltest.Open(t)
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			a := authorization.Authority{Backend: backend, Digest: digest}
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			address, stop := run(t, &config.Config{Repo: repo}, connectors.Deps{Control: backend, Registry: registry, Sink: &connector.Recorder{}, Cursors: connector.NewMemoryCursors()})
			defer func() {
				if err := stop(); err != nil {
					t.Error(err)
				}
			}()
			stamp, err := a.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			code, _ := connectortest.PostWithToken(t, "http://"+address+connector.HookPath(source.ID), "wrong-token", tc.body)
			if code != http.StatusUnauthorized {
				t.Fatalf("unauthorized security change = %d", code)
			}
			if current, err := a.Snapshot(t.Context()); err != nil || current != stamp {
				t.Fatalf("unauthenticated input changed authority: %+v, %v", current, err)
			}
			code, body := connectortest.PostWithToken(t, "http://"+address+connector.HookPath(source.ID), tc.token, tc.body)
			if code != http.StatusAccepted {
				t.Fatalf("security acceptance = %d %s", code, body)
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("queued security change left serving usable: %v", err)
			}
			if _, err := a.Publish(t.Context(), stamp); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("queued security change retained stale response: %v", err)
			}
			pending, err := a.Pending(t.Context())
			if err != nil || len(pending) != 1 {
				t.Fatalf("source fences = %+v, %v", pending, err)
			}
			if tc.deleted && pending[0].Kind != authorization.Deletion {
				t.Fatalf("source deletion fence = %+v", pending)
			}
		})
	}
}

func TestRepositoryPrivatizationKeepsResyncFenceAcrossRestart(t *testing.T) {
	for _, name := range []string{"durable receipt", "failed acceptance"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AUTH_GITHUB_TOKEN", "github-test-token")
			t.Setenv("AUTH_GITHUB_SIGNATURE", "signed-source-webhook")
			src := connector.SourceConfig{ID: "github-source", Type: github.Type, Containers: []string{"acme/api"}, Secrets: map[string]string{github.SecretToken: "AUTH_GITHUB_TOKEN", github.SecretWebhook: "AUTH_GITHUB_SIGNATURE"}}
			repo := config.Repo{Sources: []connector.SourceConfig{src}}
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: digest, MaxBytes: 1 << 24, MaxPending: 20, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			backend, err := inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			registry := connector.NewRegistry()
			if err := registry.Register(github.Type, github.Factory); err != nil {
				t.Fatal(err)
			}
			var boundary inbox.Backend = backend
			if name == "failed acceptance" {
				fault := &refusedAppend{Backend: backend}
				boundary = fault
			}
			address, stop := run(t, &config.Config{Repo: repo}, connectors.Deps{Control: boundary, Registry: registry, Sink: &connector.Recorder{}, Cursors: connector.NewMemoryCursors()})
			body := `{"action":"privatized","repository":{"full_name":"acme/api","private":true}}`
			headers := http.Header{}
			sum := hmac.New(sha256.New, []byte("signed-source-webhook"))
			_, _ = sum.Write([]byte(body))
			headers.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(sum.Sum(nil)))
			headers.Set("X-GitHub-Event", "repository")
			headers.Set("X-GitHub-Delivery", "privatization")
			status, response := connectortest.Post(t, "http://"+address+connector.HookPath(src.ID), headers, body)
			want := http.StatusAccepted
			if name == "failed acceptance" {
				want = http.StatusServiceUnavailable
			}
			if status != want {
				t.Fatalf("privatization = %d %s", status, response)
			}
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			if err := backend.Close(); err != nil {
				t.Fatal(err)
			}
			backend, err = inbox.Open(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			safety := authorization.Authority{Backend: backend, Digest: digest}
			if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("restart forgot privatization: %v", err)
			}
			pending, err := safety.Pending(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, f := range pending {
				found = found || f.Kind == authorization.Resync
			}
			if !found {
				t.Fatalf("repository change lacks durable resync fence: %+v", pending)
			}
		})
	}
}

type refusedAppend struct{ inbox.Backend }

func (b *refusedAppend) Append(_ context.Context, _ inbox.AppendRequest) (inbox.Receipt, error) {
	return inbox.Receipt{}, inbox.ErrStorage
}
