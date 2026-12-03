package conversation_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/conversation"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service/connectors"
)

func queuedService(t *testing.T, store inbox.Backend, agents ...string) (string, *connector.Recorder) {
	t.Helper()
	src := source()
	if len(agents) != 0 {
		raw, err := json.Marshal(conversation.Settings{Owner: "kyle", Agents: append([]string{"kern"}, agents...)})
		if err != nil {
			t.Fatal(err)
		}
		src.Settings = raw
	}
	reg := connector.NewRegistry()
	if err := reg.Register(conversation.Type, conversation.NewFactory(principals, lookup)); err != nil {
		t.Fatal(err)
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	rec := &connector.Recorder{}
	go func() {
		done <- connectors.Run(ctx, &config.Config{Repo: config.Repo{Sources: []connector.SourceConfig{src}}},
			connectors.Deps{Control: store, Registry: reg, Sink: rec, Cursors: connector.NewMemoryCursors(), Listener: listener})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(10 * time.Second):
			t.Error("connectors did not stop")
		}
	})
	return "http://" + listener.Addr().String() + connector.HookPath(sourceID), rec
}

func newInbox(t *testing.T) *inbox.Store {
	t.Helper()
	store, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest",
		MaxBytes: 1 << 20, MaxPending: 10, MaxPayload: 1 << 16, OutcomeRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func queuedHTTP(t *testing.T, method, url, token, key, body string) (int, []byte, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var raw json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, raw, resp.Header.Get("Location")
}

func TestConversationQueuesAndLooksUpReceiptsWithoutPostgres(t *testing.T) {
	store := newInbox(t)
	url, rec := queuedService(t, store)
	code, raw, location := queuedHTTP(t, http.MethodPost, url, env["KERN_TOKEN"], "request", ownerWords)
	var accepted conversation.Accepted
	if err := json.Unmarshal(raw, &accepted); err != nil {
		t.Fatal(err)
	}
	if code != http.StatusAccepted || accepted.Status != conversation.Queued || accepted.Receipt == nil || accepted.EventID != "" {
		t.Fatalf("POST = %d %s; want a queued receipt", code, raw)
	}
	if len(rec.Events()) != 0 {
		t.Fatal("acceptance wrote to the event sink")
	}
	base := strings.TrimSuffix(url, connector.HookPath(sourceID))
	for _, tt := range []struct {
		name        string
		status      inbox.Status
		outcomeCode string
	}{
		{"pending", inbox.Pending, ""},
		{"retryable", inbox.Retryable, "replay_failed"},
		{"committed", inbox.Committed, "stored"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.status != inbox.Pending {
				if err := store.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: accepted.Receipt.ID, Outcome: inbox.Outcome{Status: tt.status, Code: tt.outcomeCode}}); err != nil {
					t.Fatal(err)
				}
			}
			code, raw, _ := queuedHTTP(t, http.MethodGet, base+location, env["KERN_TOKEN"], "", "")
			var status conversation.ReceiptStatus
			if err := json.Unmarshal(raw, &status); err != nil {
				t.Fatal(err)
			}
			if code != http.StatusOK || status.Status != tt.status || status.Code != tt.outcomeCode {
				t.Fatalf("GET = %d %s; want %s", code, raw, tt.status)
			}
			if strings.Contains(string(raw), "Postgres for the queue") {
				t.Fatal("receipt exposed accepted text")
			}
		})
	}
	code, again, _ := queuedHTTP(t, http.MethodPost, url, env["KERN_TOKEN"], "request", ownerWords)
	var duplicate conversation.Accepted
	if err := json.Unmarshal(again, &duplicate); err != nil {
		t.Fatal(err)
	}
	if code != http.StatusAccepted || duplicate.Receipt == nil || *duplicate.Receipt != *accepted.Receipt {
		t.Fatalf("retry = %d %s; want the same receipt", code, again)
	}
}

func TestConversationRefusesBeforeAcceptance(t *testing.T) {
	for _, tt := range []struct {
		name, token, body string
		want              int
	}{
		{"unauthenticated", "unknown", ownerWords, http.StatusUnauthorized},
		{"agent denied", env["SCOUT_TOKEN"], ownerWords, http.StatusForbidden},
		{"wrong owner", env["KERN_TOKEN"], strings.Replace(ownerWords, "kyle", "robin", 1), http.StatusForbidden},
		{"unknown field", env["KERN_TOKEN"], strings.Replace(ownerWords, "{", "{\"extra\":true,", 1), http.StatusBadRequest},
		{"invalid role", env["KERN_TOKEN"], strings.Replace(ownerWords, `"role":"owner"`, `"role":"invalid"`, 1), http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newInbox(t)
			url, _ := queuedService(t, store)
			code, raw, _ := queuedHTTP(t, http.MethodPost, url, tt.token, "request", tt.body)
			if code != tt.want {
				t.Fatalf("POST = %d %s; want %d", code, raw, tt.want)
			}
			stats, err := store.Stats(t.Context())
			if err != nil || stats.Pending != 0 || stats.Sequence != 0 {
				t.Fatalf("Stats = %+v, %v; want no acceptance", stats, err)
			}
		})
	}
}

func TestConversationStorageRefusalIsNotAcknowledged(t *testing.T) {
	store := newInbox(t)
	url, rec := queuedService(t, store)
	if code, raw, _ := queuedHTTP(t, http.MethodGet, url+"/receipts/unknown", env["KERN_TOKEN"], "", ""); code != http.StatusNotFound {
		t.Fatalf("receipt lookup before the storage failure = %d %s", code, raw)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	code, raw, _ := queuedHTTP(t, http.MethodPost, url, env["KERN_TOKEN"], "request", ownerWords)
	if code != http.StatusServiceUnavailable || len(rec.Events()) != 0 {
		t.Fatalf("POST with unavailable storage = %d %s", code, raw)
	}
}

func TestConversationReceiptCallerIsolationAndExpiry(t *testing.T) {
	store := newInbox(t)
	url, _ := queuedService(t, store, "scout")
	code, raw, location := queuedHTTP(t, http.MethodPost, url, env["KERN_TOKEN"], "request", ownerWords)
	var accepted conversation.Accepted
	if err := json.Unmarshal(raw, &accepted); err != nil || accepted.Receipt == nil || code != http.StatusAccepted {
		t.Fatalf("acceptance = %d %s, %v", code, raw, err)
	}
	base := strings.TrimSuffix(url, connector.HookPath(sourceID))
	foreignCode, foreign, _ := queuedHTTP(t, http.MethodGet, base+location, env["SCOUT_TOKEN"], "", "")
	unknownCode, unknown, _ := queuedHTTP(t, http.MethodGet, url+"/receipts/unknown", env["SCOUT_TOKEN"], "", "")
	if foreignCode != http.StatusNotFound || unknownCode != foreignCode || string(foreign) != string(unknown) {
		t.Fatalf("foreign = %d %s; unknown = %d %s", foreignCode, foreign, unknownCode, unknown)
	}
	if err := store.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: accepted.Receipt.ID, Outcome: inbox.Outcome{Status: inbox.Terminal, Code: "deleted"}}); err != nil {
		t.Fatal(err)
	}
	code, raw, _ = queuedHTTP(t, http.MethodGet, base+location, env["KERN_TOKEN"], "", "")
	if code != http.StatusOK || !strings.Contains(string(raw), "terminal") || !strings.Contains(string(raw), "deleted") {
		t.Fatalf("terminal receipt = %d %s", code, raw)
	}
	if _, err := store.Prune(t.Context(), time.Now().Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	code, expired, _ := queuedHTTP(t, http.MethodGet, base+location, env["KERN_TOKEN"], "", "")
	if code != http.StatusNotFound || string(expired) != string(unknown) {
		t.Fatalf("expired = %d %s; want same not found", code, expired)
	}
}
