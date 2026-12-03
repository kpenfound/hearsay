//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/audit"
	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/service/api"
)

func TestAuditReplayRetainsHistoricalReferencesAfterOrdinaryDocumentRemoval(t *testing.T) {
	w, _ := projectionWorld(t)
	ep := w.sessionEndpoint(t, "historical-audit")
	ep.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, ep.started)
	caller := api.Caller{Principal: "kyle", Agent: "shed", Session: "historical-audit"}
	w.http(t, caller, "get_l1", map[string]any{"id": w.issue})
	if _, err := l1.New(w.pool).Delete(t.Context(), w.issue); err != nil {
		t.Fatal(err)
	}
	w.admitAudits(t)
	events, err := l0.New(w.pool).List(t.Context(), l0.ListOptions{Filter: l0.Filter{Kind: connector.KindAudit}, Limit: 10})
	if err != nil || len(events) != 1 {
		t.Fatalf("historical response audit = %+v, %v", events, err)
	}
	var record api.AuditRecord
	if err := json.Unmarshal(events[0].Payload.Native, &record); err != nil || len(record.TargetIDs) != 1 || record.TargetIDs[0] != w.issue {
		t.Fatalf("historical attribution = %+v, %v", record, err)
	}
}

type lostAuditOutcome struct {
	inbox.Backend
	lost bool
}

func (b *lostAuditOutcome) RecordOutcome(ctx context.Context, request inbox.OutcomeRequest) error {
	if !b.lost && request.Outcome.Status == inbox.Committed {
		b.lost = true
		return errors.New("lost committed audit outcome")
	}
	return b.Backend.RecordOutcome(ctx, request)
}

func TestAuditReplayDefersCutoffAndRecoversAfterCommit(t *testing.T) {
	w, _ := projectionWorld(t)
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	directory := t.TempDir()
	options := inbox.Options{Directory: directory, Deployment: "audit-recovery", ConfigDigest: "audit-recovery", MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
	store, err := inbox.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := w.calls.WithAuthorization(t.Context(), store); err != nil {
		t.Fatal(err)
	}
	args := map[string]any{"scope": w.scope}
	w.http(t, kyle, "get_bundle", args)
	cutoff, err := store.CaptureCutoff(t.Context(), "fixed")
	if err != nil {
		t.Fatal(err)
	}
	w.http(t, kyle, "get_bundle", args)
	digest, err := fixture.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	lost := &lostAuditOutcome{Backend: store}
	safety := authorization.Authority{Backend: lost, Digest: digest}
	result, err := audit.Drainer(lost, w.pool, safety).DrainThrough(t.Context(), cutoff, 0)
	if err == nil || result.Complete() {
		t.Fatalf("unconfirmed replay opened barrier: %+v, %v", result, err)
	}
	count := func(want int) {
		t.Helper()
		var got int
		if err := w.pool.QueryRow(t.Context(), `SELECT count(*) FROM l0_events WHERE kind='audit'`).Scan(&got); err != nil || got != want {
			t.Fatalf("logical audits = %d, %v; want %d", got, err, want)
		}
	}
	count(1)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = inbox.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	safety.Backend = store
	result, err = audit.Drainer(store, w.pool, safety).DrainThrough(t.Context(), cutoff, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("recovered replay = %+v, %v", result, err)
	}
	count(1)
	pending, err := store.PendingThrough(t.Context(), ^uint64(0), 0, 100)
	if err != nil || len(pending) != 1 || pending[0].Receipt.Sequence <= cutoff {
		t.Fatalf("later audit was consumed: %+v, %v", pending, err)
	}
	result, err = audit.Drainer(store, w.pool, safety).DrainThrough(t.Context(), pending[0].Receipt.Sequence, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("later window = %+v, %v", result, err)
	}
	count(2)
	if _, err := safety.Begin(t.Context(), "after-recovery", "scope", authorization.Deletion); err != nil {
		t.Fatalf("finished audit replay retained a security reservation: %v", err)
	}
}

type delayedAuditAppend struct {
	inbox.Backend
	entered chan struct{}
	resume  chan struct{}
}

func (b *delayedAuditAppend) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	if len(batch.Appends) > 0 && batch.Appends[0].Kind == "audit.event" {
		close(b.entered)
		select {
		case <-b.resume:
		case <-ctx.Done():
			return inbox.BatchResult{}, ctx.Err()
		}
	}
	return b.Backend.Accept(ctx, batch)
}

func TestDeletionExcludesDelayedAuditAppendAndWarmResponse(t *testing.T) {
	w, activity := projectionWorld(t)
	args := map[string]any{"scope": w.scope}
	w.http(t, kyle, "get_bundle", args)
	value, _ := auditFixtures.Load(w.calls)
	fixture := value.(auditFixture)
	delayed := &delayedAuditAppend{Backend: fixture.backend, entered: make(chan struct{}), resume: make(chan struct{})}
	if err := w.calls.WithAuthorization(t.Context(), delayed); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	before := activity.Total()
	go func() { _, err := w.calls.Call(t.Context(), kyle, "get_bundle", mustJSON(t, args)); result <- err }()
	select {
	case <-delayed.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("audit append never reached local boundary")
	}
	digest, err := fixture.repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	safety := authorization.Authority{Backend: fixture.backend, Digest: digest}
	if _, err := safety.Begin(t.Context(), "erase-during-append", "scope", authorization.Deletion); err != nil {
		t.Fatal(err)
	}
	close(delayed.resume)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("response escaped deletion during audit append")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("delayed audit did not stop")
	}
	if activity.Total() != before {
		t.Fatal("delayed warm response queried Postgres")
	}
	stats, err := fixture.backend.Stats(t.Context())
	if err != nil || stats.Pending != 1 {
		t.Fatal(fmt.Sprintf("stale audit appended after deletion: %+v, %v", stats, err))
	}
}

type overtakenAudit struct {
	inbox.Backend
	once  sync.Once
	first func() error
	err   error
}

func (b *overtakenAudit) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	if len(batch.Appends) > 0 && batch.Appends[0].Kind == "audit.event" {
		b.once.Do(func() { b.err = b.first() })
	}
	if b.err != nil {
		return inbox.BatchResult{}, b.err
	}
	return b.Backend.Accept(ctx, batch)
}

func TestReadRefusalsNameWhyTheAuditFailed(t *testing.T) {
	session := api.Caller{Principal: "kyle", Agent: "shed", Session: "overtaken-audit"}
	for _, tc := range []struct {
		name    string
		caller  api.Caller
		call    string
		args    func(*world) map[string]any
		warm    bool
		storage error
		status  int
		message string
	}{
		{"access changed during a warm bundle", kyle, "get_bundle", func(w *world) map[string]any { return map[string]any{"scope": w.scope} }, true, nil, http.StatusServiceUnavailable, "current authorization is unavailable"},
		{"access changed during a cold bundle", kyle, "get_bundle", func(w *world) map[string]any { return map[string]any{"scope": w.scope} }, false, nil, http.StatusServiceUnavailable, "current authorization is unavailable"},
		{"access changed during a warm handle", session, "get_l1", func(w *world) map[string]any { return map[string]any{"id": w.issue} }, true, nil, http.StatusServiceUnavailable, "current authorization is unavailable"},
		{"access changed during a cold handle", session, "get_l1", func(w *world) map[string]any { return map[string]any{"id": w.issue} }, false, nil, http.StatusServiceUnavailable, "current authorization is unavailable"},
		{"access changed during a refused handle", session, "get_l1", func(*world) map[string]any { return map[string]any{"id": "absent"} }, false, nil, http.StatusServiceUnavailable, "current authorization is unavailable"},
		{"storage failed during a warm bundle", kyle, "get_bundle", func(w *world) map[string]any { return map[string]any{"scope": w.scope} }, true, errors.New("disk failed"), http.StatusInternalServerError, "the call failed; the server log says why"},
		{"storage failed during a cold handle", session, "get_l1", func(w *world) map[string]any { return map[string]any{"id": w.issue} }, false, errors.New("disk failed"), http.StatusInternalServerError, "the call failed; the server log says why"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := projectionWorld(t)
			endpoint := w.sessionEndpoint(t, session.Session)
			endpoint.post(t, connector.KindAgentSession, map[string]any{"phase": "start"}, endpoint.started)
			value, _ := auditFixtures.Load(w.calls)
			fixture := value.(auditFixture)
			digest, err := fixture.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			if tc.warm {
				w.http(t, tc.caller, tc.call, tc.args(w))
			}
			held := &overtakenAudit{Backend: fixture.backend, first: func() error {
				if tc.storage != nil {
					return tc.storage
				}
				_, err := authorization.Authority{Backend: fixture.backend, Digest: digest}.Begin(t.Context(), "narrowed", "*", authorization.Resync)
				return err
			}}
			before, err := fixture.backend.Stats(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := w.calls.WithAuthorization(t.Context(), held); err != nil {
				t.Fatal(err)
			}
			body, err := w.calls.Call(t.Context(), tc.caller, tc.call, mustJSON(t, tc.args(w)))
			var refusal *api.Error
			if body != nil || !errors.As(err, &refusal) || refusal.Status != tc.status || refusal.Message != tc.message {
				t.Fatalf("%s = %s, %v; want %d %s", tc.call, body, err, tc.status, tc.message)
			}
			after, err := fixture.backend.Stats(t.Context())
			if err != nil || after.Pending != before.Pending {
				t.Fatalf("refused read left %d audits after %d, %v", after.Pending, before.Pending, err)
			}
		})
	}
}
