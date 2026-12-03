package window

import (
	"context"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// StateNamespace holds the singleton coordinator progress.
const StateNamespace = "processing_window"

// Task records a stage admission and its confirmed completion.
type Task struct {
	Assignment control.Assignment `json:"assignment"`
	Complete   bool               `json:"complete"`
}

// StageTiming is one finished stage of the window in Progress, including retries.
type StageTiming struct {
	Stage     control.Stage `json:"stage"`
	StartedAt time.Time     `json:"started_at"`
	Duration  time.Duration `json:"duration"`
}

// Progress retains an interrupted window, its barriers and its next admitted retry.
type Progress struct {
	Window         control.Window            `json:"window"`
	Boundary       time.Time                 `json:"boundary"`
	Captured       bool                      `json:"captured"`
	StageStartedAt time.Time                 `json:"stage_started_at"`
	Participants   []control.Participant     `json:"participants"`
	Tasks          []Task                    `json:"tasks"`
	Generation     uint64                    `json:"generation"`
	State          string                    `json:"state"`
	Failure        string                    `json:"failure,omitempty"`
	RetryAt        time.Time                 `json:"retry_at,omitempty"`
	NextAt         time.Time                 `json:"next_at"`
	Stages         []StageTiming             `json:"stages"`
	EndedOverrun   time.Duration             `json:"ended_overrun"`
	LastSuccessful control.PublishGeneration `json:"last_successful"`
}

// Status reports durable progress and local backlog without opening Postgres.
type Status struct {
	Progress
	Backlog          inbox.Stats               `json:"backlog"`
	Security         authorization.Obligations `json:"security"`
	StageDuration    time.Duration             `json:"stage_duration"`
	Overrun          time.Duration             `json:"overrun"`
	GenerationAge    time.Duration             `json:"generation_age"`
	OldestPendingAge time.Duration             `json:"oldest_pending_age"`
}

// ReadStatus combines local durable status with scheduling ages.
func ReadStatus(ctx context.Context, backend inbox.Backend, now time.Time) (Status, error) {
	current, err := control.Read[Progress](ctx, backend, StateNamespace, control.Current)
	if err != nil {
		return Status{}, err
	}
	stats, err := backend.Stats(ctx)
	if err != nil {
		return Status{}, err
	}
	security, err := authorization.ReadObligations(ctx, backend)
	if err != nil {
		return Status{}, err
	}
	out := Status{Progress: current.Value, Backlog: stats, Security: security}
	if stats.Handoff {
		out.State = "blocked"
		out.Failure = "ownership_commit_recovery"
	}
	if out.State != "" && out.State != "complete" {
		if !out.StageStartedAt.IsZero() {
			out.StageDuration = now.Sub(out.StageStartedAt)
		}
		if late := now.Sub(out.Boundary.Add(Cadence)); !out.Boundary.IsZero() && late > 0 {
			out.Overrun = late
		}
	}
	if !out.LastSuccessful.CompletedAt.IsZero() {
		out.GenerationAge = now.Sub(out.LastSuccessful.CompletedAt)
	}
	if !stats.Oldest.IsZero() {
		out.OldestPendingAge = now.Sub(stats.Oldest)
	}
	return out, nil
}
