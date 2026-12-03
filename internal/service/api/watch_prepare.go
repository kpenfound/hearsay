package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/service/distiller"
)

func (c *Calls) prepareWatches(ctx context.Context, a control.Assignment) (control.StageResult, error) {
	return c.prepareProjection(ctx,
		func(ctx context.Context) error { return c.refreshWatches(ctx, a) },
		func(ctx context.Context) error { return c.withholdWatches(ctx, a) })
}

func (c *Calls) withholdWatches(ctx context.Context, a control.Assignment) error {
	stamp, err := c.security.Wait(ctx, authorization.Stamp{})
	if err != nil {
		return err
	}
	boundaries, err := c.nextWatchBoundaries(db.WithWake(ctx, db.Projection), a, stamp)
	if err != nil {
		return err
	}
	c.watches.mu.Lock()
	c.watches.prepared = nil
	c.watches.mu.Unlock()
	return c.saveWatchBoundary(ctx, a, boundaries)
}

func (c *Calls) nextWatchBoundaries(ctx context.Context, a control.Assignment, stamp authorization.Stamp) (watchBoundaries, error) {
	completed, err := c.watchGeneration(ctx, stamp)
	if err != nil && !errors.Is(err, errAuthority) {
		return watchBoundaries{}, err
	}
	head, err := c.events.Now(ctx)
	if err != nil {
		return watchBoundaries{}, err
	}
	distilled, err := l0.NewCursors(c.db).Load(ctx, distiller.Consumer)
	if err != nil {
		return watchBoundaries{}, err
	}
	upper := head.From
	if upper.Compare(distilled) > 0 {
		upper = distilled
	}
	previous, err := l0.ParseCursor(completed.Head)
	if err != nil {
		return watchBoundaries{}, err
	}
	if upper.Compare(previous) < 0 {
		return watchBoundaries{}, fmt.Errorf("preparing watch boundary: distillation cursor precedes completed history")
	}
	if err := c.checkWatchCompletion(ctx, previous, upper); err != nil {
		return watchBoundaries{}, err
	}
	boundary := watchBoundary{Publication: control.PublishGeneration{WindowID: a.WindowID, Generation: a.Generation, Fence: a.Fence}, Head: upper.String()}
	return watchBoundaries{Completed: completed, Prepared: boundary}, nil
}

func (c *Calls) refreshWatches(ctx context.Context, a control.Assignment) error {
	stamp, err := c.security.Snapshot(ctx)
	if err != nil {
		return err
	}
	permit, err := c.security.MutateAt(ctx, stamp)
	if err != nil {
		return err
	}
	defer func() { _ = releaseReadPermit(ctx, permit) }()
	ctx = db.WithWake(ctx, db.Projection)
	boundaries, err := c.nextWatchBoundaries(ctx, a, stamp)
	if err != nil {
		return err
	}
	boundary := boundaries.Prepared
	w := c.watches
	w.mu.Lock()
	w.prepared = nil
	requests := make([]watchEntry, 0, w.current.order.Len())
	for el := w.current.order.Front(); el != nil; el = el.Next() {
		requests = append(requests, el.Value.(watchEntry))
	}
	w.mu.Unlock()
	bank := newWatchBank()
	for _, old := range requests {
		if err := control.Check(ctx); err != nil {
			return err
		}
		entry, err := c.catchUpWatch(ctx, old.request, old.key, l0.Mark{From: old.floor}, boundary, stamp, watchHistory)
		if err != nil {
			var refusal *Error
			if errors.As(err, &refusal) && refusal.Status >= 400 && refusal.Status < 500 {
				continue
			}
			return fmt.Errorf("preparing watch history: %w", err)
		}
		entry.expiresAt = old.expiresAt
		bank.put(entry)
	}
	if err := control.Check(ctx); err != nil {
		return err
	}
	current, err := c.security.Snapshot(ctx)
	if err != nil || current != stamp {
		return errAuthority
	}
	if err := c.saveWatchBoundary(ctx, a, boundaries); err != nil {
		return err
	}
	w.mu.Lock()
	if stamp.RedactionEpoch < w.redactionEpoch {
		w.mu.Unlock()
		return errAuthority
	}
	w.prepared, w.preparation, w.stamp = bank, a, stamp
	w.mu.Unlock()
	if err := releaseReadPermit(ctx, permit); err != nil {
		w.clear()
		return err
	}
	return nil
}

func (c *Calls) saveWatchBoundary(ctx context.Context, a control.Assignment, value watchBoundaries) error {
	assignment, err := control.Read[control.Assignment](ctx, c.security.Backend, control.Assignments, a.Participant)
	if err != nil {
		return err
	}
	if assignment.Value != a {
		return inbox.ErrFenced
	}
	state, err := control.Read[watchBoundaries](ctx, c.security.Backend, watchNamespace, control.Current)
	if err != nil {
		return err
	}
	change, err := control.Change(watchNamespace, control.Current, state.Version, value)
	if err != nil {
		return err
	}
	guard := inbox.Change{Namespace: control.Assignments, Key: a.Participant, Expected: assignment.Version, CheckOnly: true}
	_, err = c.security.Backend.Accept(ctx, inbox.Batch{Fence: a.Fence, Changes: []inbox.Change{guard, change}})
	return err
}

func (c *Calls) checkWatchCompletion(ctx context.Context, from, upper l0.Cursor) error {
	for from.Compare(upper) < 0 {
		before := from
		changes, err := c.events.Changes(ctx, from, l0.Filter{}, l0.MaxLimit)
		if err != nil {
			return err
		}
		targets := []string{}
		for _, change := range changes {
			if change.Cursor.Compare(upper) > 0 {
				break
			}
			target, ok, err := distiller.TargetOf(ctx, change.Event, c.events)
			if err != nil {
				return err
			}
			if ok {
				targets = append(targets, target)
			}
			from = change.Cursor
		}
		unfinished, err := queue.Unfinished(ctx, c.db, distiller.JobKind(), targets)
		if err != nil {
			return err
		}
		for _, pending := range unfinished {
			if pending {
				return fmt.Errorf("preparing watch boundary: distillation remains unfinished")
			}
		}
		if from == before || from.Compare(upper) >= 0 {
			return nil
		}
	}
	return nil
}

func (c *Calls) retainWatch(ctx context.Context, entry watchEntry, stamp authorization.Stamp) error {
	permit, err := c.security.MutateAt(ctx, stamp)
	if err != nil {
		return errAuthority
	}
	w := c.watches
	w.mu.Lock()
	w.observe(stamp)
	entry.expiresAt = time.Now().Add(w.retention)
	if stamp.RedactionEpoch >= w.redactionEpoch {
		w.current.put(entry)
	}
	w.mu.Unlock()
	if err := releaseReadPermit(ctx, permit); err != nil {
		w.clear()
		return errAuthority
	}
	return nil
}
