// Package window owns the durable schedule and completion barriers, not business work.
package window

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

var stages = []control.Stage{control.Ingest, control.Sources, control.CaptureAuthorization, control.Distill, control.Assert, control.ReconcileAuthorization, control.Housekeeping, control.Projection}

// Coordinator runs only beside the exclusive inbox owner. Each Run acquires a
// new local fence; workers use that fence at their business commit boundaries.
// Interrupted assignments retain their execution deadlines before replacement.
type Coordinator struct {
	Backend      inbox.Backend
	Clock        Clock
	StageTimeout time.Duration
}

// Run resumes durable progress or waits for the next common UTC boundary.
// Retryable stages retain their window and cutoff until a scheduled recovery.
// Cancellation preserves all progress and joins outstanding control waits.
func (c Coordinator) Run(ctx context.Context) (err error) {
	defer func() {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			err = nil
		}
	}()
	if c.Backend == nil {
		return errors.New("window coordinator requires durable storage")
	}
	if c.Clock == nil {
		c.Clock = wallClock{}
	}
	if c.StageTimeout == 0 {
		c.StageTimeout = time.Hour
	}
	if c.StageTimeout < time.Second {
		return errors.New("window stage timeout must be at least one second")
	}
	fence, err := c.Backend.AcquireFence(ctx, rand.Text())
	if err != nil {
		return fmt.Errorf("acquiring window ownership: %w", err)
	}
	for ctx.Err() == nil {
		current, err := control.Read[Progress](ctx, c.Backend, StateNamespace, control.Current)
		if err != nil {
			return fmt.Errorf("reading processing window: %w", err)
		}
		p := &current.Value
		if current.Version == 0 {
			p.NextAt = nextBoundary(c.Clock.Now())
			if err := c.save(ctx, &current, fence); err != nil {
				return err
			}
		}
		switch p.State {
		case "", "complete":
			if err := c.Clock.Wait(ctx, p.NextAt); err != nil {
				return err
			}
			if err := c.begin(ctx, &current, fence); err != nil {
				return err
			}
		case "blocked":
			if err := c.Clock.Wait(ctx, p.RetryAt); err != nil {
				return err
			}
		}
		if p.Window.Fence != fence {
			p.Window.Fence = fence
			if err := c.save(ctx, &current, fence); err != nil {
				return err
			}
		}
		if err := c.advance(ctx, &current, fence); err != nil {
			return err
		}
	}
	return nil
}

func (c Coordinator) begin(ctx context.Context, current *control.Versioned[Progress], fence uint64) error {
	registry, err := control.Read[[]control.Participant](ctx, c.Backend, control.Registry, control.Current)
	if err != nil {
		return err
	}
	now := c.Clock.Now()
	boundary := now.UTC().Truncate(Cadence)
	last := current.Value.LastSuccessful
	current.Value = Progress{
		Window:   control.Window{ID: boundary.Format("20060102T1504Z"), Fence: fence, Stage: control.Ingest, StartedAt: now},
		Boundary: boundary, StageStartedAt: now, Participants: registry.Value,
		Generation: last.Generation + 1, State: "active", LastSuccessful: last,
	}
	return c.save(ctx, current, fence)
}

func (c Coordinator) save(ctx context.Context, current *control.Versioned[Progress], fence uint64) error {
	version, err := control.Put(ctx, c.Backend, StateNamespace, control.Current, current.Version, fence, current.Value)
	if err != nil {
		return fmt.Errorf("saving processing window: %w", err)
	}
	current.Version = version
	return nil
}

func (c Coordinator) advance(ctx context.Context, current *control.Versioned[Progress], fence uint64) error {
	p := &current.Value
	if !p.Captured {
		cutoff, err := c.Backend.CaptureCutoff(ctx, p.Window.ID)
		if err != nil {
			return fmt.Errorf("capturing processing cutoff: %w", err)
		}
		p.Window.Cutoff, p.Captured = cutoff, true
		if err := c.save(ctx, current, fence); err != nil {
			return err
		}
	}
	resuming := p.State == "blocked"
	p.State, p.Failure, p.RetryAt = "active", "", time.Time{}
	if p.Window.Stage == control.Projection {
		registry, err := control.Read[[]control.Participant](ctx, c.Backend, control.Registry, control.Current)
		if err != nil {
			return err
		}
		for _, participant := range registry.Value {
			if participant.Stage == control.Projection && !slices.Contains(p.Participants, participant) {
				p.Participants = append(p.Participants, participant)
			}
		}
	}
	for _, name := range participants(*p) {
		index := slices.IndexFunc(p.Tasks, func(t Task) bool { return t.Assignment.Participant == name })
		if index < 0 {
			p.Tasks = append(p.Tasks, Task{Assignment: control.Assignment{Participant: name}})
			index = len(p.Tasks) - 1
		}
		task := &p.Tasks[index]
		if task.Complete {
			continue
		}
		if task.Assignment.ID != "" {
			completion, err := control.Read[control.Completion](ctx, c.Backend, control.Completions, task.Assignment.ID)
			if err != nil {
				return err
			}
			if completion.Version != 0 {
				if validCompletion(task.Assignment, completion.Value) && completion.Value.Complete {
					task.Complete = true
					if err := c.save(ctx, current, fence); err != nil {
						return err
					}
					continue
				}
				if !resuming {
					return c.block(ctx, current, fence, "stage_deferred", completion.Value.RetryAt)
				}
			}
			if (completion.Version == 0 || !validCompletion(task.Assignment, completion.Value)) &&
				task.Assignment.Fence != fence && c.Clock.Now().Before(task.Assignment.ExpiresAt) {
				return c.block(ctx, current, fence, "recovering_execution", task.Assignment.ExpiresAt)
			}
		}
		if err := c.assign(ctx, current, index, fence); err != nil {
			return err
		}
		task = &p.Tasks[index]
		completion, err := c.wait(ctx, task.Assignment)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				return c.block(ctx, current, fence, "stage_expired", time.Time{})
			}
			return err
		}
		if !validCompletion(task.Assignment, completion) || !completion.Complete {
			return c.block(ctx, current, fence, "stage_deferred", completion.RetryAt)
		}
		task.Complete = true
		if err := c.save(ctx, current, fence); err != nil {
			return err
		}
	}
	if p.Window.Stage == control.Ingest {
		if err := c.barrier(ctx, p.Window.Cutoff); err != nil {
			return c.block(ctx, current, fence, "ingestion_unresolved", time.Time{})
		}
	}
	if p.Window.Stage == control.Housekeeping {
		if _, err := c.Backend.Prune(ctx, c.Clock.Now()); err != nil {
			return c.block(ctx, current, fence, "retention_failed", time.Time{})
		}
	}
	if p.Window.Stage == control.Projection {
		return c.publish(ctx, current, fence)
	}
	p.finishStage(c.Clock.Now())
	p.Window.Stage = stages[slices.Index(stages, p.Window.Stage)+1]
	p.StageStartedAt, p.Tasks = c.Clock.Now(), nil
	return c.save(ctx, current, fence)
}

func (p *Progress) finishStage(now time.Time) {
	p.Stages = append(slices.Clone(p.Stages), StageTiming{Stage: p.Window.Stage, StartedAt: p.StageStartedAt, Duration: now.Sub(p.StageStartedAt)})
}

func participants(p Progress) []string {
	var names []string
	switch p.Window.Stage {
	case control.Ingest:
		names = []string{"ingress"}
	case control.Distill:
		names = []string{"distiller"}
	case control.Assert:
		names = []string{"assert-worker"}
	case control.Housekeeping:
		names = []string{"distiller", "assert-worker"}
	}
	for _, participant := range p.Participants {
		if participant.Stage == p.Window.Stage && !slices.Contains(names, participant.Name) {
			names = append(names, participant.Name)
		}
	}
	return names
}

func validCompletion(a control.Assignment, done control.Completion) bool {
	return done.AssignmentID == a.ID && done.WindowID == a.WindowID &&
		done.Participant == a.Participant && done.Fence == a.Fence
}

func (c Coordinator) assign(ctx context.Context, current *control.Versioned[Progress], index int, fence uint64) error {
	p := &current.Value
	prior, err := control.Read[control.Assignment](ctx, c.Backend, control.Assignments, p.Tasks[index].Assignment.Participant)
	if err != nil {
		return err
	}
	a := control.Assignment{ID: rand.Text(), WindowID: p.Window.ID, Cutoff: p.Window.Cutoff,
		Stage: p.Window.Stage, Participant: p.Tasks[index].Assignment.Participant,
		Fence: fence, Generation: p.Generation, ExpiresAt: c.Clock.Now().Add(c.StageTimeout)}
	p.Tasks[index].Assignment = a
	progress, err := control.Change(StateNamespace, control.Current, current.Version, *p)
	if err != nil {
		return err
	}
	admission, err := control.Change(control.Assignments, a.Participant, prior.Version, a)
	if err != nil {
		return err
	}
	result, err := c.Backend.Accept(ctx, inbox.Batch{Fence: fence, Changes: []inbox.Change{progress, admission}})
	if err != nil {
		return fmt.Errorf("admitting window stage: %w", err)
	}
	current.Version = result.Versions[0]
	return nil
}

func (c Coordinator) wait(ctx context.Context, a control.Assignment) (control.Completion, error) {
	wait, cancel := context.WithTimeout(ctx, a.ExpiresAt.Sub(c.Clock.Now()))
	defer cancel()
	for {
		done, err := control.Wait[control.Completion](wait, c.Backend, control.Completions, a.ID, 0)
		if errors.Is(err, context.DeadlineExceeded) && wait.Err() == nil {
			continue
		}
		return done.Value, err
	}
}

func (c Coordinator) block(ctx context.Context, current *control.Versioned[Progress], fence uint64, code string, retry time.Time) error {
	p := &current.Value
	p.State, p.Failure = "blocked", code
	p.RetryAt = nextBoundary(c.Clock.Now())
	if retry.After(p.RetryAt) {
		p.RetryAt = retry
	}
	return c.save(ctx, current, fence)
}

func (c Coordinator) publish(ctx context.Context, current *control.Versioned[Progress], fence uint64) error {
	registry, err := control.Read[[]control.Participant](ctx, c.Backend, control.Registry, control.Current)
	if err != nil {
		return err
	}
	for _, participant := range registry.Value {
		if participant.Stage == control.Projection && !slices.Contains(current.Value.Participants, participant) {
			return nil
		}
	}
	prior, err := control.Read[control.PublishGeneration](ctx, c.Backend, control.Generations, control.Current)
	if err != nil {
		return err
	}
	p := &current.Value
	now := c.Clock.Now()
	p.finishStage(now)
	p.EndedOverrun = max(0, now.Sub(p.Boundary.Add(Cadence)))
	p.LastSuccessful = control.PublishGeneration{WindowID: p.Window.ID, Generation: p.Generation, Fence: fence, CompletedAt: now}
	p.State, p.Failure, p.RetryAt, p.NextAt = "complete", "", time.Time{}, nextBoundary(now)
	progress, err := control.Change(StateNamespace, control.Current, current.Version, *p)
	if err != nil {
		return err
	}
	publication, err := control.Change(control.Generations, control.Current, prior.Version, p.LastSuccessful)
	if err != nil {
		return err
	}
	guard, err := control.Change(control.Registry, control.Current, registry.Version, registry.Value)
	if err != nil {
		return err
	}
	_, err = c.Backend.Accept(ctx, inbox.Batch{Fence: fence, Changes: []inbox.Change{progress, publication, guard}})
	if errors.Is(err, inbox.ErrConflict) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("publishing completed generation: %w", err)
	}
	return nil
}

func (c Coordinator) barrier(ctx context.Context, cutoff uint64) error {
	var after uint64
	for {
		records, err := c.Backend.PendingThrough(ctx, cutoff, after, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if strings.HasPrefix(record.Kind, "ingest.") {
				return errors.New("captured ingestion remains unresolved")
			}
		}
	}
}
