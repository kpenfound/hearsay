//go:build integration

package main

import (
	"net/http/httptest"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
)

func deletionControl(t *testing.T, path string) authorization.Authority {
	t.Helper()
	repo, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	backend := controltest.Open(t)
	const token = "operator-deletion-private-service-token"
	handler, err := control.NewHandler(control.ServerOptions{Backend: backend, Identity: control.Identity{Deployment: "test", ConfigDigest: digest}, Credentials: map[string]control.Access{token: {Service: true}}, MaxRequestBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("HEARSAY_CONTROL_MODE", "client")
	t.Setenv("HEARSAY_CONTROL_URL", server.URL)
	t.Setenv("HEARSAY_DEPLOYMENT", "test")
	t.Setenv("HEARSAY_CONTROL_TOKEN", token)
	return authorization.Authority{Backend: backend, Digest: digest}
}
