package service

import (
	"context"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
)

// ObserveStage binds admitted work to the readiness status carried by ctx.
func ObserveStage(ctx context.Context, handle control.StageHandler) control.StageHandler {
	return readinessFrom(ctx).ObserveStage(handle)
}

// ObserveStage labels admitted database work and retains each stage's last outcome.
// Incomplete work stays unready until that same stage completes successfully.
func (r *Readiness) ObserveStage(handle control.StageHandler) control.StageHandler {
	return func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
		reason := db.Demand
		switch a.Stage {
		case control.Ingest:
			reason = db.Ingestion
		case control.Distill:
			reason = db.Distillation
		case control.Assert:
			reason = db.Assertion
		case control.Housekeeping:
			reason = db.Housekeeping
		case control.CaptureAuthorization, control.ReconcileAuthorization:
			reason = db.Authorization
		case control.Projection:
			reason = db.Projection
		}
		result, err := handle(db.WithWake(ctx, reason), a)
		r.mu.Lock()
		if r.stages == nil {
			r.stages = make(map[control.Stage]bool)
		}
		r.stages[a.Stage] = err != nil || ctx.Err() != nil || !result.Complete
		r.mu.Unlock()
		return result, err
	}
}
