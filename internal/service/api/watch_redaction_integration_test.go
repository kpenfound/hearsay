//go:build integration

package api_test

import (
	"context"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestWatchDeletionPurgesHistoryAndArgumentsBeforeDelayedInvalidation(t *testing.T) {
	for _, when := range []string{"before preparation", "before publication"} {
		t.Run(when, func(t *testing.T) {
			var held *heldReadInvalidation
			w := newWatchWorldWith(t, func(w *watchWorld) {
				value, _ := auditFixtures.Load(w.calls)
				fixture := value.(auditFixture)
				held = &heldReadInvalidation{Backend: fixture.backend, entered: make(chan struct{}), resume: make(chan struct{}), applied: make(chan struct{})}
				if err := w.calls.WithAuthorization(t.Context(), held); err != nil {
					t.Fatal(err)
				}
				fixture.backend = held
				auditFixtures.Store(w.calls, fixture)
			})
			select {
			case <-held.entered:
			case <-time.After(time.Second):
				t.Fatal("watch invalidation did not reach its notification wait")
			}
			start := watchCall(t, w.calls, kyle, w.repo, "")
			ev := w.emit(t, w.src, "acme/w#1", connector.KindIssue, openACL)
			doc := w.distil(t, w.src, "acme/w#1", []string{w.repo}, openACL, ev)
			w.pumped(t)
			if !w.publish(t) {
				t.Fatal("initial watch window did not complete")
			}
			got := watchCall(t, w.calls, kyle, w.repo, start.Cursor)
			if len(got.Notifications) != 1 || got.Notifications[0].Event != ev {
				t.Fatalf("initial retained history = %+v", got)
			}
			var prepared control.Assignment
			if when == "before publication" {
				var complete bool
				prepared, complete = w.prepare(t)
				if !complete || w.calls.WatchProjectionStatus().PreparedEntries != 1 {
					t.Fatal("watch history did not prepare")
				}
			}
			value, _ := auditFixtures.Load(w.calls)
			fixture := value.(auditFixture)
			digest, err := fixture.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: fixture.backend, Digest: digest}
			event := connector.NewFake(connector.SourceConfig{ID: w.src}).NewEvent(connector.KindTombstone, "deleted", " ")
			event.Payload.Target = "acme/w#1"
			adapter := ingress.Events(fixture.backend, connector.SourceConfig{ID: w.src, Containers: []string{"*"}}, connector.Descriptor{Kinds: []connector.Kind{connector.KindTombstone}}, func(string) error { return nil })
			adapter.Guard = safety.AdmissionGuard
			receipt, err := adapter.Accept(t.Context(), "source", "deleted", mustJSON(t, event))
			if err != nil {
				t.Fatal(err)
			}
			drainer := ingress.Drainer{Backend: fixture.backend, Writer: &ingress.PostgresWriter{Pool: w.pool}, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
			if result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0); err != nil || !result.Complete() {
				t.Fatalf("source deletion replay = %+v, %v", result, err)
			}
			if err := deletion.Capture(t.Context(), safety, "watch-source", 0); err != nil {
				t.Fatal(err)
			}
			if _, err := w.docs.Delete(t.Context(), doc); err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "watch-source", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(t.Context(), w.pool, safety, "watch-source", proof, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := safety.Snapshot(t.Context()); err != nil {
				t.Fatalf("completed deletion did not restore trust: %v", err)
			}
			if when == "before preparation" {
				var complete bool
				prepared, complete = w.prepare(t)
				if !complete || w.calls.WatchProjectionStatus().PreparedEntries != 0 {
					t.Fatal("preparation retained pre-deletion watch arguments")
				}
			}
			w.completeGeneration(t, prepared)
			watchCall(t, w.calls, kyle, w.other, start.Cursor)
			status := w.calls.WatchProjectionStatus()
			if status.Entries != 1 || status.PreparedEntries != 0 {
				t.Fatalf("publication retained deleted watch data: %+v", status)
			}
			for range 2 {
				if !w.publish(t) {
					t.Fatal("safe watch refresh did not complete")
				}
				got := watchCall(t, w.calls, kyle, w.other, start.Cursor)
				if len(got.Notifications) != 0 || w.calls.WatchProjectionStatus().Entries != 1 {
					t.Fatal("refresh restored pre-deletion watch state")
				}
			}
			close(held.resume)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			body, err := w.calls.Call(ctx, kyle, "watch", mustJSON(t, map[string]string{"scope": w.repo, "after": start.Cursor}))
			if err != nil {
				t.Fatal(err)
			}
			result := decodeWatched(t, body)
			if len(result.Notifications) != 0 {
				t.Fatalf("authoritative catch-up restored deleted notifications: %+v", result)
			}
		})
	}
}
