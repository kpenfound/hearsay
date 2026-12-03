//go:build integration

package deletion_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/conversation"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/principal"
)

type lostDeletionResponse struct {
	inbox.Backend
	namespace string
	lost      bool
}

func (b *lostDeletionResponse) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	result, err := b.Backend.Accept(ctx, batch)
	if err == nil && !b.lost && slices.ContainsFunc(batch.Changes, func(c inbox.Change) bool { return c.Namespace == b.namespace }) {
		b.lost = true
		return inbox.BatchResult{}, errors.New("lost private completion response")
	}
	return result, err
}

func (b *lostDeletionResponse) Compact(ctx context.Context, proof inbox.Batch, cutoff uint64) (int, error) {
	n, err := b.Backend.Compact(ctx, proof, cutoff)
	if err == nil && b.namespace == "compact" && !b.lost {
		b.lost = true
		return 0, errors.New("lost compact response")
	}
	return n, err
}

func (b *lostDeletionResponse) RecordOutcome(ctx context.Context, request inbox.OutcomeRequest) error {
	err := b.Backend.RecordOutcome(ctx, request)
	if err == nil && request.Outcome.Code == "deleted" && b.namespace == "audit" && !b.lost {
		b.lost = true
		return errors.New("lost audit cleanup response")
	}
	return err
}

func TestDeletionRecoveryPreservesReceiptsAndLaterObligations(t *testing.T) {
	for _, fault := range []string{"deletion.applied", "authorization.completed", "compact", "audit"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Scratch(t, "deletion_recovery")
			repo := config.Repo{Principals: []principal.Principal{{ID: "pat", Kind: principal.KindHuman}}}
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "deletion", ConfigDigest: digest, MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			store, err := inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			faulted := &lostDeletionResponse{Backend: store, namespace: fault}
			token := strings.Repeat("d", 32)
			ident := control.Identity{Deployment: opts.Deployment, ConfigDigest: digest}
			handler, err := control.NewHandler(control.ServerOptions{Identity: ident, Backend: faulted, Credentials: map[string]control.Access{token: {Service: true}}, MaxRequestBytes: 16 << 20})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(handler)
			client, err := control.NewClient(server.URL, token, ident)
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: client, Digest: digest}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			stamp, err := safety.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ev := connector.Event{Source: "chat", NativeID: "one", Kind: connector.KindMessage, Time: time.Now().UTC(), Payload: connector.Payload{Artifact: "one", Text: "private removable payload", Author: &connector.Identity{Source: "chat", Kind: connector.IdentityUser, NativeID: "pat"}, Container: connector.Container{Kind: connector.ContainerChannel, NativeID: "team"}}, ACL: connector.ACL{{Kind: connector.ACLPublic}}}
			if _, err := l0.New(pool).Append(ctx, ev); err != nil {
				t.Fatal(err)
			}
			original := inbox.AppendRequest{Owner: "caller", Kind: "accepted", Identity: "one", Payload: []byte("private removable payload")}
			receipt, err := client.Append(ctx, original)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored", Reference: connector.EventID(ev.Source, ev.NativeID)}}); err != nil {
				t.Fatal(err)
			}
			unrelated, err := client.Append(ctx, inbox.AppendRequest{Owner: "other", Kind: "accepted", Identity: "pending", Payload: []byte("unrelated acknowledged work")})
			if err != nil {
				t.Fatal(err)
			}
			audit, err := client.Append(ctx, inbox.AppendRequest{Owner: "audit-owner", Kind: "audit.bundle", Identity: "before", Payload: []byte(`{"returned_ids":["` + connector.EventID(ev.Source, ev.NativeID) + `"]}`)})
			if err != nil {
				t.Fatal(err)
			}
			req := deletion.Request{ID: "del_recover", Selectors: []deletion.Selector{{Event: connector.EventID(ev.Source, ev.NativeID)}}, Reason: "owner request", Operator: "pat"}
			_, err = deletion.ApplyFenced(ctx, pool, repo, safety, req)
			if fault == "deletion.applied" && err == nil {
				t.Fatal("lost apply response succeeded")
			}
			if fault != "deletion.applied" && err != nil {
				t.Fatal(err)
			}
			if _, err := safety.Snapshot(ctx); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("serving after commit = %v", err)
			}
			if _, err := safety.MutateAt(ctx, stamp); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("delayed producer = %v", err)
			}
			server.Close()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			faulted.Backend = store
			server = httptest.NewServer(handler)
			defer server.Close()
			client, err = control.NewClient(server.URL, token, ident)
			if err != nil {
				t.Fatal(err)
			}
			safety.Backend = client
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := safety.Snapshot(ctx); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("restart serving = %v", err)
			}
			if err := deletion.Recover(ctx, pool, repo, safety); err != nil {
				t.Fatal(err)
			}
			if err := deletion.Capture(ctx, safety, "window", 0); err != nil {
				t.Fatal(err)
			}
			late, err := safety.Begin(ctx, "later", "other", authorization.Deletion)
			if err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "window", Expected: 1, CheckOnly: true}}
			err = deletion.Complete(ctx, pool, safety, "window", proof, 0)
			if fault != "deletion.applied" && err == nil {
				t.Fatal("lost retirement response succeeded")
			}
			if fault == "deletion.applied" && err != nil {
				t.Fatal(err)
			}
			if err := deletion.Complete(ctx, pool, safety, "window", proof, 0); err != nil {
				t.Fatal(err)
			}
			pending, err := safety.Pending(ctx)
			if err != nil || !slices.Equal(pending, []authorization.Fence{late}) {
				t.Fatalf("pending = %+v, %v", pending, err)
			}
			server.Close()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			faulted.Backend = store
			server = httptest.NewServer(handler)
			defer server.Close()
			client, err = control.NewClient(server.URL, token, ident)
			if err != nil {
				t.Fatal(err)
			}
			safety.Backend = client

			audited, err := client.LookupReceipt(ctx, "audit-owner", audit.ID)
			if err != nil || audited.Outcome.Code != "deleted" || len(audited.Payload) != 0 {
				t.Fatalf("delayed audit residue = %+v, %v", audited, err)
			}
			cleaned, err := client.LookupReceipt(ctx, original.Owner, receipt.ID)
			if err != nil || !cleaned.Redacted || len(cleaned.Payload) != 0 || cleaned.Outcome.Reference != connector.EventID(ev.Source, ev.NativeID) {
				t.Fatalf("cleaned receipt = %+v, %v", cleaned, err)
			}
			if _, err := client.LookupReceipt(ctx, "other", receipt.ID); !errors.Is(err, inbox.ErrNotFound) {
				t.Fatalf("foreign lookup = %v", err)
			}
			same, err := client.Append(ctx, original)
			if err != nil || same != receipt {
				t.Fatalf("retry = %+v, %v", same, err)
			}
			kept, err := client.LookupReceipt(ctx, "other", unrelated.ID)
			if err != nil || string(kept.Payload) != "unrelated acknowledged work" || kept.Outcome.Resolved() {
				t.Fatalf("unrelated = %+v, %v", kept, err)
			}
		})
	}
}

type lostReplayOutcome struct {
	inbox.Backend
	lost bool
}

func (b *lostReplayOutcome) RecordOutcome(ctx context.Context, req inbox.OutcomeRequest) error {
	if !b.lost && req.Outcome.Status == inbox.Committed {
		b.lost = true
		return errors.New("lost local acknowledgement after database commit")
	}
	return b.Backend.RecordOutcome(ctx, req)
}

func TestDeletionRecoversReplayCommittedBeforeLocalAcknowledgement(t *testing.T) {
	for _, name := range []string{"original revision", "admissible future revision"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Scratch(t, "deletion_replay")
			backend := controltest.Open(t)
			backend.SetCommitBarrier(db.CommitBarrier(pool))
			safety := authorization.Authority{Backend: backend, Digest: "test"}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			fake := connector.NewFake(connector.SourceConfig{ID: "source"})
			ev := fake.NewEvent(connector.KindIssue, "issue", "private removed text")
			env, _ := json.Marshal(ev)
			adapter := ingress.Adapter{Backend: backend, Source: ev.Source, Kind: ingress.EventKind, Validate: func(string, []byte) error { return nil }, Guard: safety.AdmissionGuard}
			receipt, err := adapter.Accept(ctx, "source", "one", env)
			if err != nil {
				t.Fatal(err)
			}
			broken := &lostReplayOutcome{Backend: backend}
			drainer := ingress.Drainer{Backend: broken, Writer: &ingress.PostgresWriter{Pool: pool}, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
			if result, err := drainer.DrainThrough(ctx, receipt.Sequence, 0); err == nil || result.Complete() {
				t.Fatalf("lost outcome = %+v, %v", result, err)
			}
			request := deletion.Request{ID: "del_replay", Selectors: []deletion.Selector{{Event: connector.EventID(ev.Source, ev.NativeID)}}, Reason: "forget", Operator: "pat"}
			repo := config.Repo{Principals: []principal.Principal{{ID: "pat", Kind: principal.KindHuman}}}
			if err := deletion.Prepare(ctx, safety, request); err != nil {
				t.Fatal(err)
			}
			interrupted, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			_, err = safety.Begin(interrupted, request.ID, "*", authorization.Deletion)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("admission with uncertain replay = %v", err)
			}
			drainer.Backend = backend
			running, stop := context.WithCancel(ctx)
			finished := make(chan error, 1)
			result := make(chan error, 1)
			go func() {
				finished <- control.RunParticipant(running, backend, "ingress", []control.Stage{control.Ingest}, func(admitted context.Context, a control.Assignment) (control.StageResult, error) {
					batch, err := drainer.DrainThrough(admitted, receipt.Sequence, a.Fence)
					if err == nil && batch.Complete() {
						err = deletion.Recover(admitted, pool, repo, safety)
					}
					select {
					case result <- err:
					default:
					}
					return control.StageResult{Complete: err == nil && batch.Complete()}, err
				})
			}()
			admit := controltest.Start(t, backend, controltest.Participant{Name: "ingress", Stage: control.Ingest})
			select {
			case err := <-result:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(10 * time.Second):
				t.Error("deletion replay recovery did not finish")
			}
			admit()
			stop()
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			if t.Failed() {
				return
			}
			if _, err := l0.New(pool).Get(ctx, connector.EventID(ev.Source, ev.NativeID)); !errors.Is(err, l0.ErrDeleted) {
				t.Fatalf("recovered deletion Get = %v", err)
			}
			if err := deletion.Capture(ctx, safety, "recovered", 0); err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "recovered", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(ctx, pool, safety, "recovered", proof, 0); err != nil {
				t.Fatal(err)
			}
			if name == "admissible future revision" {
				ev.NativeID += "@new"
				ev.Payload.Revision = &connector.Revision{Token: "new", EditedAt: ev.Time.Add(time.Minute)}
				ev.Payload.Text = "legitimate later content"
			}
			appended, err := l0.New(pool).Append(ctx, ev)
			if err != nil {
				t.Fatal(err)
			}
			if (name == "original revision") != (appended.Dropped != "") {
				t.Fatalf("source revision rule = %+v", appended)
			}
			if record, err := backend.LookupReceipt(ctx, ingress.Owner(ev.Source, "source"), receipt.ID); err != nil || !record.Outcome.Resolved() || len(record.Payload) != 0 {
				t.Fatalf("recovered receipt = %+v, %v", record, err)
			}
		})
	}
}

func TestConversationRepostsStayDeletedAfterCleanupAndOwnerRestart(t *testing.T) {
	for _, text := range []string{"original private words", "changed private words"} {
		t.Run(text, func(t *testing.T) {
			w := newChatWorld(t, nil)
			ctx := t.Context()
			id := w.stored(t, "forgotten", "owner", "original private words")
			w.stored(t, "unrelated", "owner", "unrelated words")
			digest, err := w.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "conversation", ConfigDigest: digest, MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			backend, err := inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			_, err = deletion.ApplyFenced(ctx, w.pool, w.repo, safety, deletion.Request{ID: "del_conversation", Selectors: []deletion.Selector{{ArtifactSource: chat, ArtifactID: "c-1/forgotten:owner"}}, Operator: "kyle", Reason: "forget"})
			if err != nil {
				t.Fatal(err)
			}
			if err := deletion.Capture(ctx, safety, "conversation", 0); err != nil {
				t.Fatal(err)
			}
			if err := deletion.Complete(ctx, w.pool, safety, "conversation", []inbox.Change{{Namespace: "deletion.boundaries", Key: "conversation", Expected: 1, CheckOnly: true}}, 0); err != nil {
				t.Fatal(err)
			}
			if err := backend.Close(); err != nil {
				t.Fatal(err)
			}
			backend, err = inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			safety.Backend = backend
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			source := w.repo.Sources[0]
			c, err := conversation.New(source, w.repo.Principals, func(string) (string, bool) { return "kern-secret", true })
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(c.HandlerQueued(ingress.Factory(backend, safety.AdmissionGuard)))
			defer server.Close()
			body, _ := json.Marshal(conversation.Request{Owner: "kyle", Conversation: "c-1", Exchange: "forgotten", Role: conversation.RoleOwner, Time: time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC), Text: text})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+connector.HookPath(chat), bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer kern-secret")
			response, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			var accepted conversation.Accepted
			err = json.NewDecoder(response.Body).Decode(&accepted)
			_ = response.Body.Close()
			if err != nil || response.StatusCode != http.StatusAccepted || accepted.Receipt == nil {
				t.Fatalf("repost = %+v code=%d error=%v", accepted, response.StatusCode, err)
			}
			writer := &ingress.PostgresWriter{Pool: w.pool, Replay: func(ctx context.Context, tx pgx.Tx, _ string, env ingress.Envelope) (inbox.Outcome, error) {
				return c.ReplayAccepted(ctx, connector.NewGate(l0.New(tx), source.ID, c.Describe(), connector.NewAllowlist(source)), env.Caller, env.Payload)
			}}
			drainer := ingress.Drainer{Backend: backend, Writer: writer, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
			if result, err := drainer.DrainThrough(ctx, accepted.Receipt.Sequence, 0); err != nil || !result.Complete() {
				t.Fatalf("repost replay = %+v, %v", result, err)
			}
			record, err := backend.LookupReceipt(ctx, ingress.Owner(chat, "kern"), accepted.Receipt.ID)
			if err != nil || record.Outcome.Code != "deleted" || record.Outcome.Status != inbox.Terminal || len(record.Payload) != 0 {
				t.Fatalf("deleted receipt = %+v, %v", record, err)
			}
			if _, err := l0.New(w.pool).Get(ctx, id); !errors.Is(err, l0.ErrDeleted) {
				t.Fatalf("deleted message = %v", err)
			}
			all, readable := w.rows(t, "c-1/forgotten:owner")
			if all != 1 || readable != 0 {
				t.Fatalf("reposted rows=%d readable=%d", all, readable)
			}
			all, readable = w.rows(t, "c-1/unrelated:owner")
			if all != 1 || readable != 1 {
				t.Fatalf("unrelated rows=%d readable=%d", all, readable)
			}
		})
	}
}

func TestDeletionCleansPendingConversationReposts(t *testing.T) {
	for _, text := range []string{"original private words", "changed private words"} {
		t.Run(text, func(t *testing.T) {
			w := newChatWorld(t, nil)
			ctx := t.Context()
			w.stored(t, "forgotten", "owner", "original private words")
			backend := controltest.Open(t)
			digest, err := w.repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			cutoff, err := backend.CaptureCutoff(ctx, "before-reposts")
			if err != nil {
				t.Fatal(err)
			}
			c, err := conversation.New(w.repo.Sources[0], w.repo.Principals, func(string) (string, bool) { return "kern-secret", true })
			if err != nil {
				t.Fatal(err)
			}
			handler := c.HandlerQueued(ingress.Factory(backend, safety.AdmissionGuard))
			post := func(exchange string) inbox.Receipt {
				t.Helper()
				body, err := json.Marshal(conversation.Request{Owner: "kyle", Conversation: "c-1", Exchange: exchange, Role: conversation.RoleOwner, Time: time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC), Text: text})
				if err != nil {
					t.Fatal(err)
				}
				req := httptest.NewRequest(http.MethodPost, connector.HookPath(chat), bytes.NewReader(body)).WithContext(ctx)
				req.Header.Set("Authorization", "Bearer kern-secret")
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, req)
				var accepted conversation.Accepted
				if err := json.Unmarshal(response.Body.Bytes(), &accepted); err != nil || response.Code != http.StatusAccepted || accepted.Receipt == nil {
					t.Fatalf("queued message = %d %s, %v", response.Code, response.Body, err)
				}
				return *accepted.Receipt
			}
			removed, unrelated := post("forgotten"), post("unrelated")
			if removed.Sequence <= cutoff {
				t.Fatal("repost must arrive after the ingestion cutoff")
			}
			_, err = deletion.ApplyFenced(ctx, w.pool, w.repo, safety, deletion.Request{ID: "del_pending_repost", Selectors: []deletion.Selector{{ArtifactSource: chat, ArtifactID: "c-1/forgotten:owner"}}, Operator: "kyle", Reason: "forget"})
			if err != nil {
				t.Fatal(err)
			}
			if err := deletion.Capture(ctx, safety, "pending", 0); err != nil {
				t.Fatal(err)
			}
			if err := deletion.Complete(ctx, w.pool, safety, "pending", []inbox.Change{{Namespace: "deletion.boundaries", Key: "pending", Expected: 1, CheckOnly: true}}, 0); err != nil {
				t.Fatal(err)
			}
			got, err := backend.LookupReceipt(ctx, ingress.Owner(chat, "kern"), removed.ID)
			if err != nil || got.Outcome.Status != inbox.Terminal || got.Outcome.Code != "deleted" || len(got.Payload) != 0 {
				t.Fatalf("deleted queued residue: status=%s code=%s payload_bytes=%d error=%v", got.Outcome.Status, got.Outcome.Code, len(got.Payload), err)
			}
			kept, err := backend.LookupReceipt(ctx, ingress.Owner(chat, "kern"), unrelated.ID)
			if err != nil || kept.Outcome.Resolved() || len(kept.Payload) == 0 {
				t.Fatalf("unrelated queued work: status=%s payload_bytes=%d error=%v", kept.Outcome.Status, len(kept.Payload), err)
			}
		})
	}
}

func TestDeletionCleansPendingStaleEventsPreservingFutureRevisions(t *testing.T) {
	for _, name := range []string{"same revision", "changed text at the deleted identity"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Scratch(t, "pending_deleted_event")
			backend := controltest.Open(t)
			repo := config.Repo{Principals: []principal.Principal{{ID: "pat", Kind: principal.KindHuman}}}
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			fake := connector.NewFake(connector.SourceConfig{ID: "source"})
			event := fake.NewEvent(connector.KindIssue, "issue", "private removed words")
			if _, err := l0.New(pool).Append(ctx, event); err != nil {
				t.Fatal(err)
			}
			if _, err := backend.CaptureCutoff(ctx, "before-arrivals"); err != nil {
				t.Fatal(err)
			}
			adapter := ingress.Adapter{Backend: backend, Source: event.Source, Kind: ingress.EventKind, Validate: func(string, []byte) error { return nil }, Guard: safety.AdmissionGuard}
			accept := func(identity string, ev connector.Event) inbox.Receipt {
				t.Helper()
				raw, err := json.Marshal(ev)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := adapter.Accept(ctx, "source", identity, raw)
				if err != nil {
					t.Fatal(err)
				}
				return receipt
			}
			if name == "changed text at the deleted identity" {
				event.Payload.Text = "changed private words"
			}
			stale := accept("stale", event)
			future := event
			future.NativeID += "@future"
			future.Payload.Revision = &connector.Revision{Token: "future", EditedAt: event.Time.Add(time.Minute)}
			future.Payload.Text = "legitimate future revision"
			kept := accept("future", future)
			_, err = deletion.ApplyFenced(ctx, pool, repo, safety, deletion.Request{ID: "del_pending", Selectors: []deletion.Selector{{Event: connector.EventID(event.Source, event.NativeID)}}, Reason: "forget", Operator: "pat"})
			if err != nil {
				t.Fatal(err)
			}
			if err := deletion.Capture(ctx, safety, "cleanup", 0); err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "cleanup", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(ctx, pool, safety, "cleanup", proof, 0); err != nil {
				t.Fatal(err)
			}
			got, err := backend.LookupReceipt(ctx, ingress.Owner(event.Source, "source"), stale.ID)
			if err != nil || got.Outcome.Status != inbox.Terminal || got.Outcome.Code != "deleted" || got.Outcome.Reference != connector.EventID(event.Source, event.NativeID) || len(got.Payload) != 0 {
				t.Fatalf("stale receipt: status=%s code=%s payload_bytes=%d error=%v", got.Outcome.Status, got.Outcome.Code, len(got.Payload), err)
			}
			retained, err := backend.LookupReceipt(ctx, ingress.Owner(event.Source, "source"), kept.ID)
			if err != nil || retained.Outcome.Resolved() || len(retained.Payload) == 0 {
				t.Fatalf("future receipt: status=%s payload_bytes=%d error=%v", retained.Outcome.Status, len(retained.Payload), err)
			}
			if _, err := safety.Snapshot(ctx); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("unreconciled future source work = %v", err)
			}
		})
	}
}

func TestDeletionWaitsForLateSourcePayloadCleanup(t *testing.T) {
	for _, kind := range []string{"ingest.github", "ingest.tracker", "ingest.work", "ingest.agent"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Scratch(t, "late_source_deletion")
			backend := controltest.Open(t)
			repo := config.Repo{Principals: []principal.Principal{{ID: "pat", Kind: principal.KindHuman}}}
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			event := connector.NewFake(connector.SourceConfig{ID: "source"}).NewEvent(connector.KindIssue, "issue", "private removed words")
			if _, err := l0.New(pool).Append(ctx, event); err != nil {
				t.Fatal(err)
			}
			cutoff, err := backend.CaptureCutoff(ctx, "ingestion")
			if err != nil {
				t.Fatal(err)
			}
			adapter := ingress.Adapter{Backend: backend, Source: event.Source, Kind: kind, Validate: func(string, []byte) error { return nil }, Guard: safety.AdmissionGuard}
			receipt, err := adapter.Accept(ctx, "source", "late", []byte(`{"text":"private removed words"}`))
			if err != nil || receipt.Sequence <= cutoff {
				t.Fatalf("late source acceptance = %+v, %v", receipt, err)
			}
			_, err = deletion.ApplyFenced(ctx, pool, repo, safety, deletion.Request{ID: "del_late_source", Selectors: []deletion.Selector{{Event: connector.EventID(event.Source, event.NativeID)}}, Operator: "pat", Reason: "forget"})
			if err != nil {
				t.Fatal(err)
			}
			for _, window := range []string{"before-replay", "after-replay"} {
				if window == "after-replay" {
					if err := backend.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: inbox.Terminal, Code: "deleted"}}); err != nil {
						t.Fatal(err)
					}
				}
				if err := deletion.Capture(ctx, safety, window, 0); err != nil {
					t.Fatal(err)
				}
				proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: window, Expected: 1, CheckOnly: true}}
				if err := deletion.Complete(ctx, pool, safety, window, proof, 0); err != nil {
					t.Fatal(err)
				}
				pending, err := safety.Pending(ctx)
				if err != nil {
					t.Fatal(err)
				}
				deleting := slices.ContainsFunc(pending, func(f authorization.Fence) bool { return f.ID == "del_late_source" })
				if deleting != (window == "before-replay") {
					t.Fatalf("deletion pending %s = %t", window, deleting)
				}
			}
		})
	}
}

// TestDeletionCompletesAmongArrivals keeps events arriving, through the private
// boundary and an owner restart, while an operator deletion is pending and after its
// boundary was captured. Arrivals neither delay it nor restore what it removed.
func TestDeletionCompletesAmongArrivals(t *testing.T) {
	for _, arrives := range []string{"before capture", "after capture"} {
		t.Run(arrives, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.Scratch(t, "deletion_arrivals")
			repo := config.Repo{Principals: []principal.Principal{{ID: "pat", Kind: principal.KindHuman}}}
			digest, err := repo.SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "deletion", ConfigDigest: digest, MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
			store, err := inbox.Open(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			credential, ident := strings.Repeat("d", 32), control.Identity{Deployment: opts.Deployment, ConfigDigest: digest}
			handler, err := control.NewHandler(control.ServerOptions{Identity: ident, Backend: store, Credentials: map[string]control.Access{credential: {Service: true}}, MaxRequestBytes: 16 << 20})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(handler)
			defer server.Close()
			client, err := control.NewClient(server.URL, credential, ident)
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: client, Digest: digest}
			if err := safety.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			removed := connector.NewFake(connector.SourceConfig{ID: "source"}).NewEvent(connector.KindIssue, "issue", "private removed words")
			if _, err := l0.New(pool).Append(ctx, removed); err != nil {
				t.Fatal(err)
			}
			id := connector.EventID(removed.Source, removed.NativeID)
			if _, err := deletion.ApplyFenced(ctx, pool, repo, safety, deletion.Request{ID: "del_arrivals", Selectors: []deletion.Selector{{Event: id}}, Operator: "pat", Reason: "forget"}); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(removed)
			if err != nil {
				t.Fatal(err)
			}
			fresh := removed
			fresh.NativeID, fresh.Payload.Artifact, fresh.Payload.Text = "other", "other", "unrelated words"
			unrelated, err := json.Marshal(fresh)
			if err != nil {
				t.Fatal(err)
			}
			type arrival struct {
				kind, identity string
				payload        []byte
				receipt        inbox.Receipt
			}
			arrivals := []*arrival{
				{kind: ingress.EventKind, identity: "stale", payload: raw},
				{kind: ingress.EventKind, identity: "unrelated", payload: unrelated},
				{kind: "ingest.tracker", identity: "stale-request", payload: raw},
				{kind: "ingest.tracker", identity: "unrelated-request", payload: unrelated},
			}
			arrive := func() {
				t.Helper()
				for _, a := range arrivals {
					adapter := ingress.Adapter{Backend: client, Source: removed.Source, Kind: a.kind, Validate: func(string, []byte) error { return nil }, Guard: safety.AdmissionGuard}
					if a.receipt, err = adapter.Accept(ctx, "source", a.identity, a.payload); err != nil {
						t.Fatalf("accepting %s during the deletion: %v", a.identity, err)
					}
				}
			}
			if arrives == "before capture" {
				arrive()
			}
			if err := deletion.Capture(ctx, safety, "cleanup", 0); err != nil {
				t.Fatal(err)
			}
			if arrives == "after capture" {
				arrive()
			}
			server.Close()
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if store, err = inbox.Open(ctx, opts); err != nil {
				t.Fatal(err)
			}
			safety.Backend = store
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "cleanup", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(ctx, pool, safety, "cleanup", proof, 0); err != nil {
				t.Fatal(err)
			}
			pending, err := safety.Pending(ctx)
			if err != nil || slices.ContainsFunc(pending, func(f authorization.Fence) bool { return f.Kind == authorization.Deletion }) {
				t.Fatalf("arrivals delayed the deletion: %+v, %v", pending, err)
			}
			outcome := func(a *arrival) inbox.Record {
				t.Helper()
				record, err := store.LookupReceipt(ctx, ingress.Owner(removed.Source, "source"), a.receipt.ID)
				if err != nil {
					t.Fatal(err)
				}
				return record
			}
			if got := outcome(arrivals[0]); got.Outcome.Code != "deleted" || len(got.Payload) != 0 {
				t.Fatalf("stale event after the deletion = %+v with %d payload bytes", got.Outcome, len(got.Payload))
			}
			for _, a := range arrivals[1:] {
				if got := outcome(a); got.Outcome.Resolved() || len(got.Payload) == 0 {
					t.Fatalf("%s after the deletion = %+v", a.identity, got.Outcome)
				}
			}
			writer := &ingress.PostgresWriter{Pool: pool, Replay: func(ctx context.Context, tx pgx.Tx, _ string, env ingress.Envelope) (inbox.Outcome, error) {
				var ev connector.Event
				if err := json.Unmarshal(env.Payload, &ev); err != nil {
					return inbox.Outcome{}, err
				}
				appended, err := l0.New(tx).Append(ctx, ev)
				if err != nil {
					return inbox.Outcome{}, err
				}
				if appended.Dropped != "" {
					return inbox.Outcome{Status: inbox.Terminal, Code: "deleted", Reference: appended.ID}, nil
				}
				return inbox.Outcome{Status: inbox.Committed, Code: "stored", Reference: appended.ID}, nil
			}}
			drainer := ingress.Drainer{Backend: store, Writer: writer, Guard: safety.ReplayGuard, Reconcile: safety.Reconcile}
			if result, err := drainer.DrainThrough(ctx, arrivals[3].receipt.Sequence, 0); err != nil || !result.Complete() {
				t.Fatalf("replaying arrivals = %+v, %v", result, err)
			}
			for a, want := range map[*arrival]string{arrivals[1]: "stored", arrivals[2]: "deleted", arrivals[3]: "stored"} {
				if got := outcome(a).Outcome.Code; got != want {
					t.Errorf("%s replayed as %q, want %q", a.identity, got, want)
				}
			}
			if _, err := l0.New(pool).Get(ctx, id); !errors.Is(err, l0.ErrDeleted) {
				t.Fatalf("removed event after replay = %v", err)
			}
		})
	}
}
