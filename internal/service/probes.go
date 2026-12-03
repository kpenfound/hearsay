package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// RegisterProbes adds local liveness and readiness paths for an initialized caller.
func RegisterProbes(mux *http.ServeMux, pool *pgxpool.Pool, judgments ...llm.Judgments) {
	local := NewReadiness()
	local.Initialized()
	RegisterLocalProbes(mux, pool, local, judgments...)
}

// RegisterLocalProbes reports only local initialization and last-known role status.
func RegisterLocalProbes(mux *http.ServeMux, pool *pgxpool.Pool, local *Readiness, judgments ...llm.Judgments) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		state := local.Status()
		var judgment *llm.JudgmentStatus
		if len(judgments) > 0 {
			value := llm.JudgmentStatus{Healthy: true}
			if judgments[0] != nil {
				value = judgments[0].Status()
			}
			judgment = &value
			if !value.Healthy {
				state.Status, state.Detail = "failed", "the last judgment failed"
			}
		}
		var activity *db.ActivitySnapshot
		if accountant := db.PoolActivity(pool); accountant != nil {
			value := accountant.Snapshot()
			activity = &value
		}
		body, _ := json.Marshal(struct {
			LocalStatus
			Judgments *llm.JudgmentStatus  `json:"judgments,omitempty"`
			Database  *db.ActivitySnapshot `json:"database,omitempty"`
		}{state, judgment, activity})
		status := http.StatusOK
		if state.Status != "ok" {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(body)
	})
}

// RunProbes serves the common HTTP surface of the distiller and assertion worker
// until cancellation, with a short graceful shutdown.
func RunProbes(ctx context.Context, name, addr string, listener net.Listener, pool *pgxpool.Pool, judgments ...llm.Judgments) error {
	if listener == nil {
		var lc net.ListenConfig
		var err error
		listener, err = lc.Listen(ctx, "tcp", addr)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("listening on %s: %w", addr, err)
		}
	}
	mux := http.NewServeMux()
	local := readinessFrom(ctx)
	RegisterLocalProbes(mux, pool, local, judgments...)
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	telemetry.Logger(ctx).InfoContext(ctx, "health probes started", "service", name, "listen", listener.Addr().String())
	done := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return errors.Join(server.Shutdown(grace), <-done)
	}
}
