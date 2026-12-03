package control

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Stage state namespaces are shared by the coordinator and participants.
const (
	Assignments = inbox.AssignmentNamespace
	Completions = "stage_completions"
	executions  = "stage_executions"
)

// StageResult is committed business evidence, interpreted by the stage's owner.
type StageResult struct {
	Complete bool
	Code     string
	Evidence []byte
	RetryAt  time.Time
}

// StageHandler performs finite work under an assignment's cancellation deadline.
type StageHandler func(context.Context, Assignment) (StageResult, error)

type execution struct {
	AssignmentID string    `json:"assignment_id"`
	Instance     string    `json:"instance"`
	ExpiresAt    time.Time `json:"expires_at"`
}

// ReleaseExecutions returns changes that end the execution leases of stopped
// participants. It is valid only under exclusive storage with every service stopped
// and a new ownership fence committed with it.
func ReleaseExecutions(ctx context.Context, backend inbox.Backend, names ...string) ([]inbox.Change, error) {
	var changes []inbox.Change
	for _, name := range names {
		lease, err := Read[execution](ctx, backend, executions, name)
		if err != nil {
			return nil, err
		}
		if lease.Version == 0 || lease.Value == (execution{}) {
			continue
		}
		change, err := Change(executions, name, lease.Version, execution{})
		if err != nil {
			return nil, err
		}
		changes = append(changes, change)
	}
	return changes, nil
}

// RunParticipant waits on the private boundary and executes only live assignments.
// The coordinator supplies a unique assignment ID and a finite ExpiresAt, and
// retries blocked work with a new assignment. A durable execution lease excludes
// duplicate service replicas. Revocation, loss of control contact, fence change
// or expiration cancels the handler; it must join all owned work before returning.
// Completion is written only after that join and is fenced with the assignment.
func RunParticipant(ctx context.Context, backend inbox.Backend, participant string, stages []Stage, handle StageHandler) (err error) {
	defer func() {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			err = nil
		}
	}()
	if backend == nil {
		<-ctx.Done()
		return nil
	}
	instance := rand.Text()
	var after uint64
	for ctx.Err() == nil {
		current, err := Wait[Assignment](ctx, backend, Assignments, participant, after)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("waiting for %s admission: %w", participant, err)
		}
		after = current.Version
		a := current.Value
		if a.ID == "" || a.WindowID == "" || a.Participant != participant || a.Fence == 0 ||
			a.ExpiresAt.IsZero() || !time.Now().Before(a.ExpiresAt) || !slices.Contains(stages, a.Stage) {
			continue
		}
		completed, err := Read[Completion](ctx, backend, Completions, a.ID)
		if err != nil {
			return fmt.Errorf("reading %s completion: %w", participant, err)
		}
		if completed.Version != 0 {
			continue
		}
		lease, err := Read[execution](ctx, backend, executions, participant)
		if err != nil {
			return fmt.Errorf("reading %s execution: %w", participant, err)
		}
		if time.Now().Before(lease.Value.ExpiresAt) {
			wait, cancel := context.WithDeadline(ctx, lease.Value.ExpiresAt)
			_, err := Wait[execution](wait, backend, executions, participant, lease.Version)
			cancel()
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				return fmt.Errorf("waiting for %s execution release: %w", participant, err)
			}
			after = 0
			continue
		}
		_, err = Put(ctx, backend, executions, participant, lease.Version, a.Fence,
			execution{AssignmentID: a.ID, Instance: instance, ExpiresAt: a.ExpiresAt})
		if errors.Is(err, inbox.ErrConflict) {
			after = 0
			continue
		}
		if errors.Is(err, inbox.ErrFenced) {
			continue
		}
		if err != nil {
			return fmt.Errorf("acquiring %s execution: %w", participant, err)
		}
		result, runErr := execute(ctx, backend, current, handle)
		if ctx.Err() != nil {
			return nil
		}
		if runErr != nil {
			result.Complete = false
			result.Code = "stage_failed"
		}
		completion := Completion{AssignmentID: a.ID, WindowID: a.WindowID, Participant: participant,
			Fence: a.Fence, Complete: result.Complete, Code: result.Code, Evidence: result.Evidence, RetryAt: result.RetryAt}
		report, err := Change(Completions, a.ID, 0, completion)
		if err != nil {
			return err
		}
		guard, err := Change(Assignments, participant, current.Version, a)
		if err != nil {
			return err
		}
		release, err := Change(executions, participant, lease.Version+1, execution{})
		if err != nil {
			return err
		}
		if _, err := backend.Accept(ctx, inbox.Batch{Fence: a.Fence, Changes: []inbox.Change{guard, report, release}}); err != nil {
			if errors.Is(err, inbox.ErrFenced) || errors.Is(err, inbox.ErrConflict) {
				continue
			}
			return fmt.Errorf("reporting %s stage: %w", participant, err)
		}
		after = current.Version + 1
	}
	return nil
}

func execute(ctx context.Context, backend inbox.Backend, assignment Versioned[Assignment], handle StageHandler) (StageResult, error) {
	a := assignment.Value
	run, cancel := context.WithDeadline(ctx, a.ExpiresAt)
	defer cancel()
	if err := checkAssignment(run, backend, assignment); err != nil {
		return StageResult{}, err
	}
	run = context.WithValue(run, admissionKey{}, admission{backend: backend, assignment: assignment})
	stopped := make(chan error, 1)
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-run.Done():
				stopped <- run.Err()
				return
			case <-tick.C:
			}
			check, done := context.WithTimeout(run, time.Second)
			err := checkAssignment(check, backend, assignment)
			done()
			if err != nil {
				cancel()
				stopped <- err
				return
			}
		}
	}()
	result, err := handle(run, a)
	runErr := run.Err()
	cancel()
	watchErr := <-stopped
	if runErr != nil || (watchErr != nil && !errors.Is(watchErr, context.Canceled)) {
		return result, errors.Join(err, runErr, watchErr)
	}
	if err != nil {
		return result, err
	}
	check, done := context.WithDeadline(ctx, a.ExpiresAt)
	defer done()
	return result, checkAssignment(check, backend, assignment)
}

func checkAssignment(ctx context.Context, backend inbox.Backend, assignment Versioned[Assignment]) error {
	current, err := Read[Assignment](ctx, backend, Assignments, assignment.Value.Participant)
	if err != nil {
		return err
	}
	if current.Version != assignment.Version {
		return errors.New("stage assignment revoked")
	}
	stats, err := backend.Stats(ctx)
	if err != nil {
		return err
	}
	if stats.Fence != assignment.Value.Fence || stats.Handoff {
		return inbox.ErrFenced
	}
	return ctx.Err()
}

type admissionKey struct{}

type admission struct {
	backend    inbox.Backend
	assignment Versioned[Assignment]
}

// Check verifies an admitted context against the durable assignment and ownership
// fence before business IO. Authoritative commits use durable reservations.
// Unadmitted synchronous callers retain
// their ordinary context cancellation semantics.
func Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	active, ok := ctx.Value(admissionKey{}).(admission)
	if !ok {
		return nil
	}
	if !time.Now().Before(active.assignment.Value.ExpiresAt) {
		return context.DeadlineExceeded
	}
	check, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return checkAssignment(check, active.backend, active.assignment)
}
