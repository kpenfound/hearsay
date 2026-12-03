package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// GuardSecurityStage fences derived ACL, visibility and reach changes during admitted work.
// A failed stage retains its logical window's obligation for admitted recovery.
func GuardSecurityStage(ctx context.Context, repo config.Repo, backend inbox.Backend, handle control.StageHandler) (control.StageHandler, error) {
	if backend == nil {
		return handle, nil
	}
	digest, err := repo.SecurityDigest()
	if err != nil {
		return nil, err
	}
	authority := authorization.Authority{Backend: backend, Digest: digest}.WithSources(repo.Sources)
	if err := authority.Initialize(ctx); err != nil {
		return nil, err
	}
	return func(ctx context.Context, assignment control.Assignment) (control.StageResult, error) {
		if err := control.Check(ctx); err != nil {
			return control.StageResult{}, err
		}
		raw, _ := json.Marshal([]string{assignment.WindowID, assignment.Participant, string(assignment.Stage)})
		sum := sha256.Sum256(raw)
		id := "stage-" + hex.EncodeToString(sum[:])
		f, err := authority.Begin(ctx, id, assignment.Participant, authorization.Processing)
		if errors.Is(err, inbox.ErrFenced) {
			prior, err := control.Read[control.StageResult](ctx, backend, "authorization.stages", id)
			if err != nil {
				return control.StageResult{}, err
			}
			if prior.Version == 0 || !prior.Value.Complete {
				return control.StageResult{}, authorization.ErrUnsafe
			}
			return prior.Value, nil
		}
		if err != nil {
			return control.StageResult{}, err
		}
		result, err := handle(ctx, assignment)
		if err != nil || !result.Complete {
			return result, err
		}
		if err := control.Check(ctx); err != nil {
			return result, err
		}
		current, err := backend.LoadState(ctx, control.Assignments, assignment.Participant)
		if err != nil {
			return result, err
		}
		var admitted control.Assignment
		if err := json.Unmarshal(current.Data, &admitted); err != nil {
			return result, fmt.Errorf("decoding security stage admission: %w", err)
		}
		if admitted != assignment {
			return result, inbox.ErrFenced
		}
		evidence, err := control.Change("authorization.stages", id, 0, result)
		if err != nil {
			return result, err
		}
		proof := []inbox.Change{evidence, {Namespace: control.Assignments, Key: assignment.Participant, Expected: current.Version, CheckOnly: true}}
		return result, authority.CompleteAdmitted(ctx, f, proof, assignment.Fence)
	}, nil
}
