package service_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/internal/service"
)

func TestLocalProbeStates(t *testing.T) {
	local := service.NewReadiness()
	mux := http.NewServeMux()
	service.RegisterLocalProbes(mux, nil, local)
	for _, tc := range []struct {
		name   string
		change func()
		status int
		state  string
	}{
		{"initializing", func() {}, 503, "initializing"},
		{"usable", local.Initialized, 200, "ok"},
		{"database failure", func() { local.DatabaseResult(errors.New("private database address")) }, 503, "failed"},
		{"database recovery", func() { local.DatabaseResult(nil) }, 200, "ok"},
		{"stage failure", func() { local.StageResult(errors.New("private model completion")) }, 503, "failed"},
		{"other database success preserves stage failure", func() { local.DatabaseResult(nil) }, 503, "failed"},
		{"stage recovery", func() { local.StageResult(nil) }, 200, "ok"},
		{"read projections unavailable", func() { local.ReadProjectionResult(errors.New("internal read state")) }, 503, "failed"},
		{"other stage success preserves read projection failure", func() { local.StageResult(nil) }, 503, "failed"},
		{"read projection recovery preserves stage failure", func() {
			local.StageResult(errors.New("private stage outcome"))
			local.ReadProjectionResult(nil)
		}, 503, "failed"},
		{"recovered stage and read projections", func() { local.StageResult(nil) }, 200, "ok"},
		{"watch projections unavailable", func() { local.WatchProjectionResult(errors.New("internal watch state")) }, 503, "failed"},
		{"read projection success preserves watch projection failure", func() { local.ReadProjectionResult(nil) }, 503, "failed"},
		{"watch projection recovery", func() { local.WatchProjectionResult(nil) }, 200, "ok"},
		{"missing model", local.ModelUnavailable, 503, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.change()
			for range 10 {
				live := httptest.NewRecorder()
				mux.ServeHTTP(live, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil))
				if live.Code != 200 || live.Body.String() != "ok\n" {
					t.Fatalf("liveness = %d %s", live.Code, live.Body)
				}
				ready := httptest.NewRecorder()
				mux.ServeHTTP(ready, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
				if ready.Code != tc.status || !strings.Contains(ready.Body.String(), `"status":"`+tc.state+`"`) {
					t.Fatalf("readiness = %d %s", ready.Code, ready.Body)
				}
				if strings.Contains(ready.Body.String(), "private") {
					t.Fatal("probe leaked an error")
				}
			}
		})
	}
}
