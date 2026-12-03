package service_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/service"
)

func TestAdmittedStageReadiness(t *testing.T) {
	local := service.NewReadiness()
	local.Initialized()
	mux := http.NewServeMux()
	service.RegisterLocalProbes(mux, nil, local)
	failure := errors.New("private stage failure")
	for _, tc := range []struct {
		name   string
		stage  control.Stage
		result control.StageResult
		err    error
		cancel bool
		want   int
	}{
		{name: "incomplete", stage: control.Distill, result: control.StageResult{Code: "work_deferred"}, want: 503},
		{name: "housekeeping preserves incomplete distillation", stage: control.Housekeeping, result: control.StageResult{Complete: true}, want: 503},
		{name: "distillation recovery", stage: control.Distill, result: control.StageResult{Complete: true}, want: 200},
		{name: "error overrides complete", stage: control.Assert, result: control.StageResult{Complete: true}, err: failure, want: 503},
		{name: "distillation preserves assertion failure", stage: control.Distill, result: control.StageResult{Complete: true}, want: 503},
		{name: "assertion recovery", stage: control.Assert, result: control.StageResult{Complete: true}, want: 200},
		{name: "missing model", stage: control.Assert, result: control.StageResult{Code: "model_unavailable"}, want: 503},
		{name: "canceled attempt cannot recover", stage: control.Assert, result: control.StageResult{Complete: true}, cancel: true, want: 503},
		{name: "completed retry", stage: control.Assert, result: control.StageResult{Complete: true}, want: 200},
		{name: "ACL reconciliation failure", stage: control.ReconcileAuthorization, result: control.StageResult{}, err: failure, want: 503},
		{name: "capture cannot clear failed verification", stage: control.CaptureAuthorization, result: control.StageResult{Complete: true}, want: 503},
		{name: "ACL reconciliation recovery", stage: control.ReconcileAuthorization, result: control.StageResult{Complete: true}, want: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			a := control.Assignment{ID: "attempt", Stage: tc.stage}
			handle := local.ObserveStage(func(_ context.Context, got control.Assignment) (control.StageResult, error) {
				if got != a {
					t.Fatalf("assignment = %+v, want %+v", got, a)
				}
				return tc.result, tc.err
			})
			result, err := handle(ctx, a)
			if !reflect.DeepEqual(result, tc.result) || !errors.Is(err, tc.err) {
				t.Fatalf("stage = %+v, %v; want %+v, %v", result, err, tc.result, tc.err)
			}
			local.DatabaseResult(nil)
			ready := httptest.NewRecorder()
			mux.ServeHTTP(ready, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
			if ready.Code != tc.want {
				t.Fatalf("ready = %d %s, want %d", ready.Code, ready.Body, tc.want)
			}
		})
	}
}
