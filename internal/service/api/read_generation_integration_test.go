//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/l2"
	"github.com/kpenfound/hearsay/internal/service/api"
)

type projectionFaultDB struct {
	api.DB
	target string
	failed atomic.Bool
}
type projectionErrorRow struct{}

func readWithoutCompletionAge(t *testing.T, body []byte) []byte {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		t.Fatal(err)
	}
	var freshness map[string]json.RawMessage
	if err := json.Unmarshal(fields["freshness"], &freshness); err != nil {
		t.Fatal(err)
	}
	delete(freshness, "age_seconds")
	fields["freshness"], _ = json.Marshal(freshness)
	encoded, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func (projectionErrorRow) Scan(...any) error { return errors.New("projection database unavailable") }
func (q *projectionFaultDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if q.failed.Load() {
		for _, arg := range args {
			if id, ok := arg.(string); ok && id == q.target {
				return projectionErrorRow{}
			}
		}
	}
	return q.DB.QueryRow(ctx, sql, args...)
}

func TestFailedReadRefreshKeepsCompletedResultsAndLabelsColdReads(t *testing.T) {
	w, activity := projectionWorld(t)
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	db := &projectionFaultDB{DB: w.pool, target: w.issue}
	calls, err := api.NewCalls(db, fixture.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := calls.WithAuthorization(t.Context(), fixture.backend); err != nil {
		t.Fatal(err)
	}
	if err := calls.EnableReadProjections(t.Context()); err != nil {
		t.Fatal(err)
	}
	w.server.Close()
	w.calls = calls
	w.server = httptest.NewServer(api.Handler(calls, w.pool))
	t.Cleanup(w.server.Close)
	backend := fixture.backend
	fence, err := backend.AcquireFence(t.Context(), "failed-projection")
	if err != nil {
		t.Fatal(err)
	}
	completed := control.PublishGeneration{WindowID: "completed", Generation: 1, Fence: fence, CompletedAt: time.Now().Add(-time.Minute).UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, 0, fence, completed); err != nil {
		t.Fatal(err)
	}
	w.http(t, kyle, "get_l1", map[string]any{"id": w.issue})
	original := w.http(t, kyle, "get_bundle", map[string]any{"scope": w.scope})
	resolveArgs := map[string]any{"text": "pending-alias"}
	originalResolve := w.http(t, kyle, "resolve", resolveArgs)
	if err := l2.New(w.pool).PutEntity(t.Context(), l2.Entity{ID: "code:pending-alias", Type: l2.TypeProject, Name: "pending-alias", Aliases: []string{"pending-alias"}, Origin: l2.OriginConfig}); err != nil {
		t.Fatal(err)
	}
	w.putIn(w.scope, w.project+"#123", "issue", 12, "Prepared content awaiting completion.", connector.ACL{{Kind: connector.ACLPublic}})
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- calls.RunReadProjections(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	admit := func(id string, want bool) control.Assignment {
		t.Helper()
		prior, err := control.Read[control.Assignment](t.Context(), backend, control.Assignments, "api-reads")
		if err != nil {
			t.Fatal(err)
		}
		assignment := control.Assignment{ID: id, WindowID: "next", Generation: 2, Fence: fence, Participant: "api-reads", Stage: control.Projection, ExpiresAt: time.Now().Add(time.Minute)}
		if _, err := control.Put(t.Context(), backend, control.Assignments, assignment.Participant, prior.Version, fence, assignment); err != nil {
			t.Fatal(err)
		}
		wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		completion, err := control.Wait[control.Completion](wait, backend, control.Completions, id, 0)
		if err != nil || completion.Value.Complete != want {
			t.Fatalf("refresh completion = %+v, %v; want %v", completion, err, want)
		}
		return assignment
	}
	db.failed.Store(true)
	admit("partial-failure", false)
	if status := calls.ReadProjectionStatus(); status.PreparedEntries != 0 || status.Generation != completed {
		t.Fatalf("failed refresh published partial results: %+v", status)
	}
	before := activity.Total()
	body := w.http(t, kyle, "get_bundle", map[string]any{"scope": w.scope})
	if !bytes.Equal(readWithoutCompletionAge(t, body), readWithoutCompletionAge(t, original)) || activity.Total() != before {
		t.Fatalf("failed refresh lost completed bank: %s", body)
	}
	resolved := w.http(t, kyle, "resolve", resolveArgs)
	if !bytes.Equal(readWithoutCompletionAge(t, resolved), readWithoutCompletionAge(t, originalResolve)) || activity.Total() != before {
		t.Fatalf("failed refresh leaked a partially prepared request: %s", resolved)
	}
	db.failed.Store(false)
	cold := w.http(t, kyle, "get_bundle", map[string]any{"scope": w.scope, "directive": "evt:unknown:directive"})
	if !bytes.Contains(cold, []byte("Prepared content awaiting")) || !bytes.Contains(cold, []byte("authoritative_read")) || calls.ReadProjectionStatus().Generation != completed {
		t.Fatalf("cold read misreported completion: %s", cold)
	}
	db.failed.Store(false)
	assignment := admit("retry-preparation", true)
	next := control.PublishGeneration{WindowID: assignment.WindowID, Generation: 2, Fence: fence, CompletedAt: time.Now().UTC()}
	if _, err := control.Put(t.Context(), backend, control.Generations, control.Current, 1, fence, next); err != nil {
		t.Fatal(err)
	}
	body = w.http(t, kyle, "get_bundle", map[string]any{"scope": w.scope})
	if !bytes.Contains(body, []byte("Prepared content awaiting")) || !bytes.Contains(body, []byte("completed_window")) {
		t.Fatalf("successful retry did not publish: %s", body)
	}
}
