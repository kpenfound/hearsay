package connectors

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/audit"
	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/window"
)

// SourcesParticipant names the window participant that hosts exactly these sources.
func SourcesParticipant(sources []string) string {
	names := slices.Clone(sources)
	slices.Sort(names)
	sum := sha256.Sum256([]byte(strings.Join(names, "\x00")))
	return fmt.Sprintf("sources-%x", sum[:16])
}

func recoverOwner(ctx context.Context, safety authorization.Authority, deployment string, pool *pgxpool.Pool) error {
	return safety.RecoverOwner(ctx, deployment, db.CommitBarrier(pool))
}

func windowRunners(ctx context.Context, cfg *config.Config, deps *Deps, access *hostedAccess, owner bool) error {
	if cfg.Control.Mode == "" {
		return nil
	}
	if deps.RunSources == nil {
		names := slices.Clone(deps.Sources)
		if len(names) == 0 {
			for _, source := range cfg.Repo.Sources {
				names = append(names, source.ID)
			}
		}
		name := SourcesParticipant(names)
		if err := control.Register(ctx, deps.Control, control.Participant{Name: name, Stage: control.Sources}); err != nil {
			return err
		}
		deps.RunSources = func(ctx context.Context, run func(context.Context, uint64) error) error {
			return control.RunParticipant(ctx, deps.Control, name, []control.Stage{control.Sources},
				func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
					err := run(ctx, a.Fence)
					return control.StageResult{Complete: err == nil}, err
				})
		}
	}
	if owner && deps.RunIngestion == nil {
		if err := control.Register(ctx, deps.Control, control.Participant{Name: "audits", Stage: control.Housekeeping}); err != nil {
			return err
		}
		security, err := service.SourceAccessAuthorization(cfg.Repo, deps.Control, deps.Pool, access.source())
		if err != nil {
			return err
		}
		securityStages := []control.Stage{control.CaptureAuthorization, control.ReconcileAuthorization}
		for _, stage := range securityStages {
			if err := control.Register(ctx, deps.Control, control.Participant{Name: "authorization", Stage: stage}); err != nil {
				return err
			}
		}
		coordinator := window.Coordinator{Backend: deps.Control, Clock: deps.WindowClock, StageTimeout: deps.WindowStageTimeout}
		deps.RunIngestion = func(ctx context.Context, drainer *ingress.Drainer) error {
			return service.RunAll(ctx, map[string]service.RunFunc{
				"audits": func(ctx context.Context) error {
					digest, err := cfg.Repo.SecurityDigest()
					if err != nil {
						return err
					}
					drainer := audit.Drainer(deps.Control, deps.Pool, authorization.Authority{Backend: deps.Control, Digest: digest})
					return control.RunParticipant(ctx, deps.Control, "audits", []control.Stage{control.Housekeeping}, service.ObserveStage(ctx, func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
						result, err := drainer.DrainThrough(ctx, a.Cutoff, a.Fence)
						return control.StageResult{Complete: err == nil && result.Complete()}, err
					}))
				},
				"coordinator": coordinator.Run,
				"authorization": func(ctx context.Context) error {
					return control.RunParticipant(ctx, deps.Control, "authorization", securityStages, security)
				},
				"ingress": func(ctx context.Context) error {
					return control.RunParticipant(ctx, deps.Control, "ingress", []control.Stage{control.Ingest},
						func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
							digest, err := cfg.Repo.SecurityDigest()
							if err != nil {
								return control.StageResult{}, err
							}
							safety := authorization.Authority{Backend: deps.Control, Digest: digest}
							if err := recoverOwner(ctx, safety, cfg.Control.Deployment, deps.Pool); err != nil {
								return control.StageResult{}, err
							}
							result, err := drainer.DrainThrough(ctx, a.Cutoff, a.Fence)
							if err == nil && result.Complete() {
								err = deletion.Recover(ctx, deps.Pool, cfg.Repo, safety)
							}
							evidence, encodeErr := json.Marshal(result)
							if encodeErr != nil {
								return control.StageResult{}, fmt.Errorf("encoding ingestion barrier: %w", encodeErr)
							}
							return control.StageResult{Complete: err == nil && result.Complete(), Evidence: evidence}, err
						})
				},
			})
		}
	}
	return nil
}
