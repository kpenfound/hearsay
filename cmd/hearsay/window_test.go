package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/window"
)

func TestWindowStatusUsesPrivateProgressWithoutDatabase(t *testing.T) {
	backend := controltest.Open(t)
	token := "01234567890123456789012345678901"
	t.Setenv("HEARSAY_CONTROL_TOKEN", token)
	t.Setenv("HEARSAY_DATABASE_URL", "postgres://unreachable.invalid/hearsay")
	p := window.Progress{Window: control.Window{ID: "active", Cutoff: 7, Stage: control.Assert},
		State: "blocked", Failure: "stage_deferred", Boundary: time.Now().Add(-time.Hour),
		StageStartedAt: time.Now().Add(-time.Minute),
		LastSuccessful: control.PublishGeneration{WindowID: "completed", Generation: 3, CompletedAt: time.Now().Add(-2 * time.Hour)}}
	if _, err := control.Put(t.Context(), backend, window.StateNamespace, control.Current, 0, 0, p); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.Append(t.Context(), inbox.AppendRequest{Owner: "source", Kind: "ingest.event", Identity: "queued", Payload: []byte("queued")}); err != nil {
		t.Fatal(err)
	}
	digest, err := (config.Repo{}).SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	handler, err := control.NewHandler(control.ServerOptions{Backend: backend, MaxRequestBytes: 16 << 20,
		Identity: control.Identity{Deployment: "test", ConfigDigest: digest}, Credentials: map[string]control.Access{token: {Service: true}}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	var stdout, stderr bytes.Buffer
	if err := run(t.Context(), []string{"window-status", "--deployment", "test", "--control-url", server.URL}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	var status window.Status
	if err := json.Unmarshal(stdout.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if status.Window.Cutoff != 7 || status.Window.Stage != control.Assert || status.LastSuccessful.Generation != 3 ||
		status.Backlog.Pending != 1 || status.Failure != "stage_deferred" || status.Overrun <= 0 || status.GenerationAge < time.Hour {
		t.Fatalf("window-status = %+v", status)
	}
}
