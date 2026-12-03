package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
)

const securitySettling = 5 * time.Second

// SourceAuthorization handles admitted capture and authoritative ACL reconciliation.
// Capture runs after source commits and before derived work; reconciliation follows assertion.
// Reservations held by concurrent reads and acceptances are waited out within a bounded
// interval and the whole attempt repeated; longer ones defer the stage.
// Its caller registers both stages before the coordinator starts.
func SourceAuthorization(repo config.Repo, backend inbox.Backend, pool *pgxpool.Pool) (control.StageHandler, error) {
	return SourceAccessAuthorization(repo, backend, pool, SourceAccess{})
}

// SourceAccess is what the hosted connectors say of the access accepted requests
// give. Its functions are called only inside an admitted stage.
type SourceAccess struct {
	Domains func() []connector.AccessDomain
	Claims  authorization.AccessClaims
}

// SourceAccessAuthorization also records, once reconciliation has finished, what
// the sources' current revisions prove, so later acceptances that leave access
// unchanged need no fence.
func SourceAccessAuthorization(repo config.Repo, backend inbox.Backend, pool *pgxpool.Pool, access SourceAccess) (control.StageHandler, error) {
	if backend == nil || pool == nil {
		return nil, authorization.ErrUnsafe
	}
	digest, err := repo.SecurityDigest()
	if err != nil {
		return nil, err
	}
	safety := authorization.Authority{Backend: backend, Digest: digest}
	handle := func(ctx context.Context, assignment control.Assignment) (control.StageResult, error) {
		if !control.Admitted(ctx) {
			return control.StageResult{}, authorization.ErrUnsafe
		}
		if err := control.Check(ctx); err != nil {
			return control.StageResult{}, err
		}
		switch assignment.Stage {
		case control.CaptureAuthorization:
			boundary, err := safety.SourceBoundaryFor(ctx, assignment.WindowID)
			if errors.Is(err, inbox.ErrNotFound) {
				settled, listErr := safety.SourceCompletions(ctx)
				if listErr != nil {
					return control.StageResult{}, listErr
				}
				tokens := make([]authorization.Fence, 0, len(settled))
				for _, source := range settled {
					tokens = append(tokens, source.Fence)
				}
				boundary, err = safety.CaptureSources(ctx, assignment.WindowID, tokens)
			}
			if err != nil {
				return control.StageResult{}, err
			}
			if err := deletion.Capture(ctx, safety, assignment.WindowID, assignment.Fence); err != nil {
				return control.StageResult{}, err
			}
			evidence, err := json.Marshal(boundary)
			return control.StageResult{Complete: err == nil, Evidence: evidence}, err
		case control.ReconcileAuthorization:
			return reconcileSourceAuthorization(ctx, safety, pool, assignment, access)
		default:
			return control.StageResult{}, authorization.ErrUnsafe
		}
	}
	settled := func(ctx context.Context, assignment control.Assignment) (control.StageResult, error) {
		deadline := time.Now().Add(securitySettling)
		for {
			result, err := handle(ctx, assignment)
			if !errors.Is(err, authorization.ErrUnsafe) && !errors.Is(err, inbox.ErrConflict) {
				return result, err
			}
			wait, cancel := context.WithDeadline(ctx, deadline)
			quiet := safety.Quiesce(wait)
			cancel()
			if quiet != nil || !time.Now().Before(deadline) {
				return result, err
			}
		}
	}
	return func(ctx context.Context, assignment control.Assignment) (control.StageResult, error) {
		return readinessFrom(ctx).ObserveStage(settled)(ctx, assignment)
	}, nil
}

func reconcileSourceAuthorization(ctx context.Context, safety authorization.Authority, pool *pgxpool.Pool, assignment control.Assignment, access SourceAccess) (control.StageResult, error) {
	boundary, err := safety.SourceBoundaryFor(ctx, assignment.WindowID)
	if err != nil {
		return control.StageResult{}, err
	}
	guard, err := safety.VerificationGuard(ctx)
	if err != nil {
		return control.StageResult{}, err
	}
	var sources []string
	for _, source := range boundary.Sources {
		id, _, _ := strings.Cut(source.Fence.Scope, "/")
		if !slices.Contains(sources, id) {
			sources = append(sources, id)
		}
	}
	if len(sources) != 0 {
		tx, err := db.Begin(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return control.StageResult{}, err
		}
		err = l1.New(tx).VerifySourceACLs(ctx, sources)
		if err == nil {
			err = tx.Commit(ctx)
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = tx.Rollback(cleanup)
		cancel()
		if err != nil {
			return control.StageResult{}, fmt.Errorf("verifying derived source authorization: %w", err)
		}
	}
	if err := control.Check(ctx); err != nil {
		return control.StageResult{}, err
	}
	current, err := safety.Backend.LoadState(ctx, control.Assignments, assignment.Participant)
	if err != nil {
		return control.StageResult{}, err
	}
	var admitted control.Assignment
	if err := json.Unmarshal(current.Data, &admitted); err != nil {
		return control.StageResult{}, fmt.Errorf("decoding authorization reconciliation admission: %w", err)
	}
	if admitted != assignment {
		return control.StageResult{}, inbox.ErrFenced
	}
	proof := []inbox.Change{{Namespace: control.Assignments, Key: assignment.Participant, Expected: current.Version, CheckOnly: true}}
	if err := safety.CompleteSources(ctx, boundary, guard, proof, assignment.Fence); err != nil {
		return control.StageResult{}, err
	}
	if err := deletion.Complete(ctx, pool, safety, assignment.WindowID, proof, assignment.Fence); err != nil {
		return control.StageResult{}, err
	}
	if access.Domains != nil {
		if err := safety.EstablishAccess(ctx, access.Domains(), access.Claims, inventory(pool), proof, assignment.Fence); err != nil {
			return control.StageResult{}, err
		}
	}
	evidence, err := json.Marshal(boundary)
	return control.StageResult{Complete: err == nil, Evidence: evidence}, err
}

func inventory(pool *pgxpool.Pool) func(context.Context, connector.AccessDomain) (authorization.AccessInventory, error) {
	return func(ctx context.Context, domain connector.AccessDomain) (out authorization.AccessInventory, err error) {
		tx, err := db.Begin(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return out, err
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_ = tx.Rollback(cleanup)
			cancel()
		}()
		store := l0.New(tx)
		lists, err := store.HeldLists(ctx, domain.Sources)
		if err != nil {
			return out, err
		}
		out.Lists, out.Complete = held(lists), true
		containers, all := authorization.TracksArtifacts(domain, out.Lists)
		if all || len(containers) != 0 {
			artifacts, err := store.HeldArtifacts(ctx, domain.Sources, containers, authorization.MaxAccessArtifacts+1)
			if err != nil {
				return out, err
			}
			out.Complete = len(artifacts) <= authorization.MaxAccessArtifacts
			if out.Complete {
				out.Artifacts = held(artifacts)
			}
		}
		return out, tx.Commit(ctx)
	}
}

func held(in []l0.HeldAccess) []authorization.AccessHeld {
	out := make([]authorization.AccessHeld, 0, len(in))
	for _, h := range in {
		out = append(out, authorization.AccessHeld{AccessRef: connector.AccessRef{Source: h.Source, Container: h.Container, Artifact: h.Artifact}, ACL: h.ACL, Count: h.Artifacts})
	}
	return out
}
