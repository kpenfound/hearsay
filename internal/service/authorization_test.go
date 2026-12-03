package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service"
)

func TestSecurityStageRequiresCurrentCompleteBusinessEvidence(t *testing.T) {
	for _, name := range []string{"completed", "deferred", "failed", "replaced assignment"} {
		t.Run(name, func(t *testing.T) {
			backend := controltest.Open(t)
			repo := config.Repo{}
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			if err := safety.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			assignment := control.Assignment{ID: "attempt", WindowID: "window", Participant: "worker", Stage: control.Assert, ExpiresAt: time.Now().UTC().Add(time.Minute)}
			version, err := control.Put(t.Context(), backend, control.Assignments, assignment.Participant, 0, 0, assignment)
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			handle, err := service.GuardSecurityStage(t.Context(), repo, backend, func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
				calls++
				if _, err := safety.Snapshot(ctx); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("derived mutation left serving admitted: %v", err)
				}
				if calls == 1 {
					switch name {
					case "deferred":
						return control.StageResult{Code: "deferred"}, nil
					case "failed":
						return control.StageResult{}, errors.New("transaction failed")
					case "replaced assignment":
						replacement := assignment
						replacement.ID = "replacement"
						if _, err := control.Put(ctx, backend, control.Assignments, assignment.Participant, version, 0, replacement); err != nil {
							t.Fatal(err)
						}
					}
				}
				return control.StageResult{Complete: true, Evidence: []byte("committed work")}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			result, err := handle(t.Context(), assignment)
			if name == "completed" {
				if err != nil || !result.Complete {
					t.Fatalf("stage completion = %+v, %v", result, err)
				}
				if _, err := safety.Snapshot(t.Context()); err != nil {
					t.Fatal(err)
				}
				if _, err := handle(t.Context(), assignment); err != nil || calls != 1 {
					t.Fatalf("logical stage duplicated effects: %d, %v", calls, err)
				}
				return
			}
			if name == "replaced assignment" && !errors.Is(err, inbox.ErrFenced) {
				t.Fatalf("superseded stage completed: %+v, %v", result, err)
			}
			if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("incomplete stage restored serving: %v", err)
			}
			if name == "replaced assignment" {
				return
			}
			result, err = handle(t.Context(), assignment)
			if err != nil || !result.Complete {
				t.Fatalf("admitted recovery = %+v, %v", result, err)
			}
			if _, err := safety.Snapshot(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
