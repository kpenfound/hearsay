package control

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Registry and Generations identify durable participant and publication state.
const (
	Registry    = "window_registry"
	Generations = "window_generations"
	Current     = "current"
)

// Participant registers required work for subsequent windows.
// A retained registration remains required across disconnects and restarts.
type Participant struct {
	Name  string `json:"name"`
	Stage Stage  `json:"stage"`
}

// Register adds a required participant idempotently. At most 64 registrations
// are supported. A name may participate in several stages.
func Register(ctx context.Context, backend inbox.Backend, participant Participant) error {
	if participant.Name == "" || len(participant.Name) > 128 ||
		!slices.Contains([]Stage{Sources, Ingest, CaptureAuthorization, Distill, Assert, ReconcileAuthorization, Housekeeping, Projection}, participant.Stage) {
		return fmt.Errorf("registering window participant: %w", inbox.ErrInvalid)
	}
	for {
		current, err := Read[[]Participant](ctx, backend, Registry, Current)
		if err != nil {
			return fmt.Errorf("reading window participants: %w", err)
		}
		if slices.Contains(current.Value, participant) {
			return nil
		}
		if len(current.Value) >= 64 {
			return fmt.Errorf("registering window participant: %w", inbox.ErrCapacity)
		}
		next := append(current.Value, participant)
		slices.SortFunc(next, func(a, b Participant) int {
			if a.Stage < b.Stage {
				return -1
			}
			if a.Stage > b.Stage {
				return 1
			}
			if a.Name < b.Name {
				return -1
			}
			if a.Name > b.Name {
				return 1
			}
			return 0
		})
		_, err = Put(ctx, backend, Registry, Current, current.Version, 0, next)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		return err
	}
}

// RunProjection registers bounded preparation work and waits for admission.
// The handler stages disposable data under Assignment.Generation. It must keep
// the current generation readable and expose staged data only when the matching
// PublishGeneration appears in Generations/Current. A lost preparation must
// fail closed or use an authoritative read; publication never makes it durable.
func RunProjection(ctx context.Context, backend inbox.Backend, name string, prepare StageHandler) error {
	if err := Register(ctx, backend, Participant{Name: name, Stage: Projection}); err != nil {
		return err
	}
	return RunParticipant(ctx, backend, name, []Stage{Projection}, prepare)
}
