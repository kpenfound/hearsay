//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/service/api"
)

type heldResponse struct {
	*httptest.ResponseRecorder
	entered chan struct{}
	resume  chan struct{}
}

func (w heldResponse) Write(raw []byte) (int, error) {
	close(w.entered)
	<-w.resume
	return w.ResponseRecorder.Write(raw)
}

func TestAPIAuthorizationFencesTransportsAndFallback(t *testing.T) {
	for _, transport := range []string{"http", "mcp"} {
		t.Run(transport, func(t *testing.T) {
			world := newWorld(t)
			backend := controltest.Open(t)
			if err := world.calls.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			digest, err := repo(world.src).SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			stamp, err := safety.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			path, body := "/v1/get_l1", `{"id":"`+world.issue+`"}`
			if transport == "mcp" {
				path, body = "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_l1","arguments":{"id":"`+world.issue+`"}}}`
			}
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
			request.Header.Set(api.PrincipalHeader, "kyle")
			request.Header.Set(api.AuthorizationHeader, "Bearer test-kyle-api-credential")
			writer := heldResponse{ResponseRecorder: httptest.NewRecorder(), entered: make(chan struct{}), resume: make(chan struct{})}
			finished := make(chan struct{})
			go func() { api.Handler(world.calls, world.pool).ServeHTTP(writer, request); close(finished) }()
			select {
			case <-writer.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("response never reached transport")
			}
			changed := make(chan error, 1)
			go func() {
				_, err := safety.Begin(t.Context(), "revoke", "repository", authorization.Resync)
				changed <- err
			}()
			observed, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := safety.Wait(observed, stamp); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-changed:
				t.Fatalf("revocation crossed active response write: %v", err)
			default:
			}
			close(writer.resume)
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				t.Fatal("transport did not finish")
			}
			select {
			case err := <-changed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("response kept revocation blocked")
			}
			if writer.Code != http.StatusOK || !strings.Contains(writer.Body.String(), "Move the lock") {
				t.Fatalf("admitted response = %d %s", writer.Code, writer.Body.String())
			}
			raw, _ := json.Marshal(map[string]string{"id": world.issue})
			if _, err := world.calls.Call(t.Context(), kyle, "get_l1", raw); err == nil {
				t.Fatal("authoritative fallback bypassed pending fence")
			} else {
				var refusal *api.Error
				if !errors.As(err, &refusal) || refusal.Status != http.StatusServiceUnavailable {
					t.Fatalf("fallback refusal = %v", err)
				}
			}
			request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
			request.Header.Set(api.PrincipalHeader, "kyle")
			request.Header.Set(api.AuthorizationHeader, "Bearer test-kyle-api-credential")
			refused := httptest.NewRecorder()
			api.Handler(world.calls, world.pool).ServeHTTP(refused, request)
			if strings.Contains(refused.Body.String(), "Move the lock") || !strings.Contains(refused.Body.String(), "authorization is unavailable") {
				t.Fatalf("fenced transport leaked response: %d %s", refused.Code, refused.Body.String())
			}
		})
	}
}
