package window

import (
	"context"
	"slices"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// Rewind returns the changes that restart an unfinished window from ingestion under
// its retained identity, cutoff and generation, with every participant renamed by
// rename, and end the stopped participants' execution leases. Completed stages keep
// their durable security evidence. It is valid only under exclusive storage with
// every service stopped and a new ownership fence committed with it.
func Rewind(ctx context.Context, backend inbox.Backend, rename func(control.Participant) control.Participant) ([]inbox.Change, error) {
	registry, err := control.Read[[]control.Participant](ctx, backend, control.Registry, control.Current)
	if err != nil {
		return nil, err
	}
	names := []string{"ingress", "distiller", "assert-worker"}
	var changes []inbox.Change
	renamed := func(all []control.Participant) []control.Participant {
		var out []control.Participant
		for _, p := range all {
			names = append(names, p.Name)
			if next := rename(p); !slices.Contains(out, next) {
				out = append(out, next)
			}
		}
		return out
	}
	if registry.Version != 0 {
		change, err := control.Change(control.Registry, control.Current, registry.Version, renamed(registry.Value))
		if err != nil {
			return nil, err
		}
		changes = append(changes, change)
	}
	current, err := control.Read[Progress](ctx, backend, StateNamespace, control.Current)
	if err != nil {
		return nil, err
	}
	if p := current.Value; current.Version != 0 && p.State != "" && p.State != "complete" {
		p.Participants = renamed(p.Participants)
		p.Window.Stage, p.Tasks, p.Stages, p.State, p.Failure = control.Ingest, nil, nil, "active", ""
		change, err := control.Change(StateNamespace, control.Current, current.Version, p)
		if err != nil {
			return nil, err
		}
		changes = append(changes, change)
	}
	slices.Sort(names)
	leases, err := control.ReleaseExecutions(ctx, backend, slices.Compact(names)...)
	return append(changes, leases...), err
}
