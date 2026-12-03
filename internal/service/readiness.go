package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// Readiness holds last-known local role status. It never probes Postgres.
type Readiness struct {
	mu             sync.Mutex
	initialized    bool
	failures       map[string]bool
	stages         map[control.Stage]bool
	controlPending bool
	backlog        *inbox.Stats
}

// LocalStatus is safe to expose on the public probe surface.
type LocalStatus struct {
	Status  string       `json:"status"`
	Detail  string       `json:"detail,omitempty"`
	Backlog *inbox.Stats `json:"backlog,omitempty"`
}

// NewReadiness starts in the initializing state.
func NewReadiness() *Readiness {
	return &Readiness{failures: make(map[string]bool)}
}

// Initialized reports completion of service initialization.
func (r *Readiness) Initialized() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures == nil {
		r.failures = make(map[string]bool)
	}
	r.initialized = true
}

// DatabaseResult reports the result of real database work, without retaining errors.
func (r *Readiness) DatabaseResult(err error) {
	r.report("database", err != nil)
}

// StageResult reports a failed stage or its successful recovery.
func (r *Readiness) StageResult(err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	r.report("stage", err != nil)
}

// ReadProjectionResult reports whether read refresh and invalidation loops can run.
func (r *Readiness) ReadProjectionResult(err error) {
	r.report("read_projection", err != nil)
}

// WatchProjectionResult reports whether watch refresh and subscriptions can run.
func (r *Readiness) WatchProjectionResult(err error) {
	r.report("watch_projection", err != nil)
}

// ModelUnavailable marks a worker without its required model capability unusable.
func (r *Readiness) ModelUnavailable() { r.report("model", true) }

func (r *Readiness) report(component string, failed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures == nil {
		r.failures = make(map[string]bool)
	}
	r.failures[component] = failed
}

// Status reads only reported local state; database reachability may have changed.
func (r *Readiness) Status() LocalStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := LocalStatus{Status: "ok"}
	if r.backlog != nil {
		stats := *r.backlog
		out.Backlog = &stats
	}
	for _, component := range []string{"control", "storage_capacity", "database", "stage", "read_projection", "watch_projection", "model"} {
		failed := r.failures[component]
		if component == "stage" {
			for _, stageFailed := range r.stages {
				failed = failed || stageFailed
			}
		}
		if failed {
			out.Status = "failed"
			out.Detail = map[string]string{
				"control":          "durable storage or private control is unavailable",
				"storage_capacity": "durable storage capacity is exhausted",
				"database":         "the last database operation failed",
				"stage":            "the last processing stage failed",
				"read_projection":  "read projections are unavailable",
				"watch_projection": "watch projections are unavailable",
				"model":            "the required model tier is unavailable",
			}[component]
			return out
		}
	}
	if !r.initialized || r.controlPending {
		out.Status, out.Detail = "initializing", "service initialization is incomplete"
	}
	return out
}

// InitializeReadiness preserves startup schema validation and monitors only the
// durable private boundary. The caller must call the returned stop function,
// which cancels and joins the monitor before dependencies are closed.
func InitializeReadiness(ctx context.Context, pool *pgxpool.Pool, backend inbox.Backend, cfg config.Control, supplied ...*Readiness) (*Readiness, func(), error) {
	r := NewReadiness()
	if len(supplied) > 0 && supplied[0] != nil {
		r = supplied[0]
	}
	if pool != nil {
		if err := db.CheckSchema(db.WithWake(ctx, db.Startup), pool); err != nil {
			return nil, nil, err
		}
	}
	r.Initialized()
	if backend == nil {
		return r, func() {}, nil
	}
	r.mu.Lock()
	r.controlPending = true
	r.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			check, stop := context.WithTimeout(ctx, 2*time.Second)
			stats, err := backend.Stats(check)
			stop()
			r.mu.Lock()
			r.controlPending = false
			r.failures["control"] = err != nil
			if err == nil {
				r.backlog = &stats
				r.failures["storage_capacity"] = (cfg.MaxPending > 0 && stats.Pending >= cfg.MaxPending) || (cfg.MaxBytes > 0 && stats.Bytes >= cfg.MaxBytes)
			}
			r.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return r, func() { cancel(); <-done }, nil
}

type readinessKey struct{}

// WithReadiness attaches local status and reports real database operation results.
func WithReadiness(ctx context.Context, r *Readiness) context.Context {
	return db.WithDatabaseObserver(context.WithValue(ctx, readinessKey{}, r), r.DatabaseResult)
}

func readinessFrom(ctx context.Context) *Readiness {
	if r, ok := ctx.Value(readinessKey{}).(*Readiness); ok {
		return r
	}
	r := NewReadiness()
	r.Initialized()
	return r
}
