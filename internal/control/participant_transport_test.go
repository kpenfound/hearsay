package control_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestParticipantAcrossPrivateBoundary(t *testing.T) {
	for _, reason := range []string{"completion", "revocation", "lost contact"} {
		t.Run(reason, func(t *testing.T) {
			store, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			h, err := control.NewHandler(control.ServerOptions{Backend: store,
				Identity:    control.Identity{Deployment: "test", ConfigDigest: "digest"},
				Credentials: map[string]control.Access{serviceToken: {Service: true}}, MaxRequestBytes: 4096})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(h)
			defer server.Close()
			peer := client(t, server.URL, serviceToken)
			fence, err := peer.AcquireFence(t.Context(), "coordinator")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
				Fence: fence, Stage: control.Assert, ExpiresAt: time.Now().Add(time.Minute)}
			version, err := control.Put(t.Context(), peer, control.Assignments, a.Participant, 0, fence, a)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			started, release, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
			stopped := make(chan error, 1)
			go func() {
				stopped <- control.RunParticipant(ctx, peer, a.Participant, []control.Stage{control.Assert},
					func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
						close(started)
						select {
						case <-ctx.Done():
						case <-release:
						}
						close(joined)
						return control.StageResult{Complete: true, Evidence: []byte("committed work")}, nil
					})
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("private assignment did not reach the participant")
			}
			switch reason {
			case "completion":
				close(release)
			case "revocation":
				replacement := a
				replacement.ID = "replacement"
				replacement.ExpiresAt = time.Now().Add(-time.Second)
				if _, err := control.Put(t.Context(), peer, control.Assignments, a.Participant, version, fence, replacement); err != nil {
					t.Fatal(err)
				}
			case "lost contact":
				server.Close()
			}
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Fatal("handler survived loss of its private admission")
			}
			if reason == "completion" {
				wait, done := context.WithTimeout(t.Context(), 5*time.Second)
				defer done()
				completed, err := control.Wait[control.Completion](wait, peer, control.Completions, a.ID, 0)
				if err != nil || !completed.Value.Complete || string(completed.Value.Evidence) != "committed work" {
					t.Fatalf("private completion = %+v, %v", completed, err)
				}
				cancel()
			}
			if reason == "revocation" {
				cancel()
			}
			select {
			case err := <-stopped:
				if reason == "completion" && err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("participant did not join its private control checks")
			}
			completed, err := control.Read[control.Completion](t.Context(), store, control.Completions, a.ID)
			if err != nil || completed.Value.Complete != (reason == "completion") {
				t.Fatalf("durable completion after %s = %+v, %v", reason, completed, err)
			}
		})
	}
}
