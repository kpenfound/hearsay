//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/service"
)

func TestACLReplayKeepsDerivedServingFenced(t *testing.T) {
	for _, operation := range []string{"get_l1", "search", "get_bundle"} {
		t.Run(operation, func(t *testing.T) {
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
			event, err := l0.New(world.pool).Get(t.Context(), connector.EventID(world.src, world.project+"#12"))
			if err != nil {
				t.Fatal(err)
			}
			event.NativeID += "@private"
			event.ID = connector.EventID(event.Source, event.NativeID)
			event.Payload.Revision = &connector.Revision{Token: "private", EditedAt: day.Add(24 * time.Hour)}
			event.ACL = connector.ACL{{Kind: connector.ACLIdentity, Source: world.src, NativeID: kyleNode}}
			payload, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			adapter := ingress.Events(backend, connector.SourceConfig{ID: world.src, Containers: []string{"*"}}, connector.Descriptor{Kinds: []connector.Kind{event.Kind}}, func(string) error { return nil })
			adapter.Guard = safety.AdmissionGuard
			receipt, err := adapter.Accept(t.Context(), "source", "privatization", payload)
			if err != nil {
				t.Fatal(err)
			}
			drainer := ingress.Drainer{Backend: backend, Writer: &ingress.PostgresWriter{Pool: world.pool}, Guard: safety.ReplayGuard}
			result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0)
			if err != nil || !result.Complete() {
				t.Fatalf("ACL replay = %+v, %v", result, err)
			}
			stored, err := l1.New(world.pool).Get(t.Context(), world.issue)
			if err != nil || !stored.ACL.Equal(connector.ACL{{Kind: connector.ACLPublic}}) {
				t.Fatalf("derived document before processing = %+v, %v", stored.ACL, err)
			}
			args, _ := json.Marshal(map[string]string{"id": world.issue})
			if operation == "search" {
				args, _ = json.Marshal(map[string]string{"query": "lock", "scope": world.scope})
			}
			if operation == "get_bundle" {
				args, _ = json.Marshal(map[string]string{"scope": world.scope})
			}
			response, err := world.calls.Call(t.Context(), sam, operation, args)
			if err == nil {
				t.Fatalf("L0 replay authorized a stale derived response: %s", response)
			}
			if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("L0 commit established derived authorization: %v", err)
			}
			backend.SetCommitBarrier(db.CommitBarrier(world.pool))
			fence, err := backend.AcquireFence(t.Context(), "coordinator")
			if err != nil {
				t.Fatal(err)
			}
			handle, err := service.SourceAuthorization(repo(world.src), backend, world.pool)
			if err != nil {
				t.Fatal(err)
			}
			run, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() {
				stopped <- control.RunParticipant(run, backend, "authorization", []control.Stage{control.CaptureAuthorization, control.ReconcileAuthorization}, handle)
			}()
			defer func() {
				cancel()
				if err := <-stopped; err != nil {
					t.Error(err)
				}
			}()
			admit := func(id string, stage control.Stage, complete bool) {
				t.Helper()
				prior, err := backend.LoadState(t.Context(), control.Assignments, "authorization")
				if err != nil {
					t.Fatal(err)
				}
				assignment := control.Assignment{ID: id, WindowID: "derived-acls", Participant: "authorization", Stage: stage, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
				if _, err := control.Put(t.Context(), backend, control.Assignments, "authorization", prior.Version, fence, assignment); err != nil {
					t.Fatal(err)
				}
				wait, done := context.WithTimeout(t.Context(), 5*time.Second)
				defer done()
				result, err := control.Wait[control.Completion](wait, backend, control.Completions, id, 0)
				if err != nil || result.Value.Complete != complete {
					t.Fatalf("%s completion = %+v, %v; want complete=%v", stage, result.Value, err, complete)
				}
			}
			admit("capture", control.CaptureAuthorization, true)
			admit("unsafe-verification", control.ReconcileAuthorization, false)
			if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("stale ACL verification reopened serving: %v", err)
			}
			stored.ACL = event.ACL
			stored.L0Refs = []string{event.ID}
			if _, err := l1.New(world.pool).Put(t.Context(), stored.Document); err != nil {
				t.Fatal(err)
			}
			admit("verified-reconciliation", control.ReconcileAuthorization, true)
			if _, err := safety.Snapshot(t.Context()); err != nil {
				t.Fatalf("verified ACL reconciliation did not reopen serving: %v", err)
			}
			response, err = world.calls.Call(t.Context(), sam, operation, args)
			if operation == "get_l1" {
				if err == nil {
					t.Fatalf("revoked reader received the private document: %s", response)
				}
			} else if err != nil || bytes.Contains(response, []byte(world.issue)) {
				t.Fatalf("revoked reader's %s = %s, %v", operation, response, err)
			}
			response, err = world.calls.Call(t.Context(), kyle, operation, args)
			if err != nil || !bytes.Contains(response, []byte(world.issue)) {
				t.Fatalf("retained reader's %s = %s, %v", operation, response, err)
			}
		})
	}
}

func TestSourceDeletionCompletesOnlyAfterDerivedReconciliation(t *testing.T) {
	for _, operation := range []string{"get_l1", "search", "get_bundle"} {
		t.Run(operation, func(t *testing.T) {
			w := newWorldIn(t, dbtest.Scratch(t, "source_deletion"))
			backend := controltest.Open(t)
			if err := w.calls.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			digest, err := repo(w.src).SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			fake := connector.NewFake(connector.SourceConfig{ID: w.src})
			ev := fake.NewEvent(connector.KindTombstone, "deleted", " ")
			ev.Payload.Target = w.project + "#12"
			payload, _ := json.Marshal(ev)
			adapter := ingress.Events(backend, connector.SourceConfig{ID: w.src, Containers: []string{"*"}}, connector.Descriptor{Kinds: []connector.Kind{connector.KindTombstone}}, func(string) error { return nil })
			adapter.Guard = safety.AdmissionGuard
			receipt, err := adapter.Accept(t.Context(), "source", "deleted", payload)
			if err != nil {
				t.Fatal(err)
			}
			drainer := ingress.Drainer{Backend: backend, Writer: &ingress.PostgresWriter{Pool: w.pool}, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
			if result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0); err != nil || !result.Complete() {
				t.Fatalf("source deletion replay=%+v, %v", result, err)
			}
			pending, err := safety.Pending(t.Context())
			if err != nil || len(pending) != 1 || pending[0].Kind != authorization.Deletion {
				t.Fatalf("source deletion fences=%+v, %v", pending, err)
			}
			args := map[string]string{"id": w.issue}
			if operation == "search" {
				args = map[string]string{"scope": w.scope, "query": "lock"}
			}
			if operation == "get_bundle" {
				args = map[string]string{"scope": w.scope}
			}
			code, _ := w.post(t, "/v1/"+operation, kyle, string(mustJSON(t, args)))
			if code != http.StatusServiceUnavailable {
				t.Fatalf("replayed source deletion %s=%d", operation, code)
			}
			if err := deletion.Capture(t.Context(), safety, "source", 0); err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "source", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(t.Context(), w.pool, safety, "source", proof, 0); err == nil {
				t.Fatal("source receipt retired stale derived content")
			}
			if _, err := l1.New(w.pool).Delete(t.Context(), w.issue); err != nil {
				t.Fatal(err)
			}
			if err := deletion.Complete(t.Context(), w.pool, safety, "source", proof, 0); err != nil {
				t.Fatal(err)
			}
			if err := deletion.Complete(t.Context(), w.pool, safety, "source", proof, 0); err != nil {
				t.Fatalf("repeat source completion=%v", err)
			}
			code, body := w.post(t, "/v1/"+operation, kyle, string(mustJSON(t, args)))
			if operation == "get_l1" {
				if code != http.StatusNotFound {
					t.Fatalf("deleted get_l1=%d %s", code, body)
				}
			} else if code != http.StatusOK || bytes.Contains(body, []byte(w.issue)) {
				t.Fatalf("reconciled %s=%d %s", operation, code, body)
			}
			if _, err := l1.New(w.pool).Get(t.Context(), w.pr); err != nil {
				t.Fatalf("unrelated document lost=%v", err)
			}
		})
	}
}
