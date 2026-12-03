package discord_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/discord"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/poll"
)

type refusedReadyDebt struct {
	inbox.Backend
	refused atomic.Bool
}

func (b *refusedReadyDebt) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	for _, change := range batch.Changes {
		if change.Namespace == "connector.resync" && b.refused.CompareAndSwap(false, true) {
			return inbox.BatchResult{}, errors.New("outage recovery obligation unavailable")
		}
	}
	return b.Backend.Accept(ctx, batch)
}

func TestGatewayRetriesReadyWhenDurableGapObligationFails(t *testing.T) {
	opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 20, MaxPending: 10, MaxPayload: 1 << 16, OutcomeRetention: time.Hour}
	local, err := inbox.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = local.Close() }()
	backend := &refusedReadyDebt{Backend: local}
	handshakes := make(chan int, 4)
	var gateway string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		if err := ws.WriteJSON(map[string]any{"op": 10, "d": map[string]any{"heartbeat_interval": 5000}}); err != nil {
			return
		}
		var hello struct{ Op int }
		if err := ws.ReadJSON(&hello); err != nil {
			return
		}
		handshakes <- hello.Op
		if err := ws.WriteJSON(map[string]any{"op": 0, "t": "READY", "s": 1, "d": map[string]string{"session_id": "session", "resume_gateway_url": gateway}}); err != nil {
			return
		}
		for {
			var msg any
			if err := ws.ReadJSON(&msg); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	gateway = "ws" + strings.TrimPrefix(server.URL, "http")
	src := connector.SourceConfig{ID: "chat", Type: discord.Type, Containers: []string{replayPublic}, Secrets: map[string]string{"token": "BOT_TOKEN_ENV"},
		Settings: json.RawMessage(fmt.Sprintf(`{"guild":%q,"gateway_url":%q}`, replayGuild, gateway))}
	_, stop := runRuntime(t, src, func(o *connector.RuntimeOptions) {
		o.Windowed = true
		o.Acceptance = ingress.Factory(backend, nil)
		o.Resyncs = connector.LocalResyncs{Backend: backend}
	})
	defer stop()
	for attempt := range 2 {
		select {
		case op := <-handshakes:
			if op != 2 {
				t.Fatalf("handshake %d = %d, want IDENTIFY until READY obligations commit", attempt, op)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("gateway did not retry refused READY")
		}
	}
	poll.Until(t, "the retried READY to record its durable gap walk", func() bool {
		debt, err := (connector.LocalResyncs{Backend: local}).Resyncs(t.Context(), src.ID)
		if err != nil {
			t.Fatal(err)
		}
		return len(debt) == 1 && debt[0].Owed
	})
	stop()
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	local, err = inbox.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	debt, err := (connector.LocalResyncs{Backend: local}).Resyncs(t.Context(), src.ID)
	if err != nil || len(debt) != 1 || !debt[0].Owed {
		t.Fatalf("recovered READY gap obligation = %+v, %v", debt, err)
	}

}
