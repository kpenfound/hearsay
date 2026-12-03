package api_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/principal"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func TestProtectedCallsRequireAvailableTrustBeforeAuthoritativeFallback(t *testing.T) {
	for _, name := range []string{"get_l1", "watch", "delete"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AUTH_TRUST_READER", "test-reader-credential")
			calls, err := api.NewCalls(nil, config.Repo{Principals: []principal.Principal{{ID: "reader", Kind: principal.KindHuman, TokenEnv: "AUTH_TRUST_READER"}}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, setup := range []string{"unconfigured", "failed initialization"} {
				t.Run(setup, func(t *testing.T) {
					if setup == "failed initialization" {
						if err := calls.WithAuthorization(t.Context(), nil); err == nil {
							t.Fatal("missing authority initialized")
						}
					}
					_, err := calls.Call(t.Context(), api.Caller{Principal: "reader"}, name, json.RawMessage("{}"))
					var refusal *api.Error
					if !errors.As(err, &refusal) || refusal.Status != http.StatusServiceUnavailable {
						t.Fatalf("untrusted call = %v", err)
					}
				})
			}
		})
	}
}
