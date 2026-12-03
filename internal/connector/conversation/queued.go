package conversation

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/push"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// AcceptanceKind identifies a conversation request whose revision is decided at replay.
const AcceptanceKind = "ingest.conversation"

// Queued is durable local acceptance awaiting ingestion replay.
const Queued Outcome = "queued"

// ReceiptStatus contains no accepted text or other caller's attribution.
type ReceiptStatus struct {
	Receipt inbox.Receipt `json:"receipt"`
	Status  inbox.Status  `json:"status"`
	Code    string        `json:"code,omitempty"`
	EventID string        `json:"event_id,omitempty"`
}

// HandlerQueued authenticates, validates and durably accepts messages without Postgres.
func (c *Connector) HandlerQueued(factory connector.AcceptanceFactory) http.Handler {
	return c.handler(nil, factory(c.source, AcceptanceKind, c.validateAccepted))
}

func (c *Connector) validateAccepted(caller string, raw []byte) error {
	if !c.agents[caller] {
		return fmt.Errorf("agent is not allowed: %w", push.ErrForbidden)
	}
	var req Request
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return fmt.Errorf("decoding accepted conversation: %w", push.ErrBadRequest)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("decoding accepted conversation: %w", push.ErrBadRequest)
	}
	return c.check(req)
}

func isReceipt(r *http.Request, source string) bool {
	return r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, connector.HookPath(source)+"/receipts/")
}

func (c *Connector) enqueue(w http.ResponseWriter, r *http.Request, queue connector.Acceptance, agent string, req Request) {
	identity := r.Header.Get("Idempotency-Key")
	if len(identity) > 256 || (identity != "" && strings.TrimSpace(identity) != identity) {
		respond(w, http.StatusBadRequest, Refusal{Error: "Idempotency-Key must be 1 to 256 bytes without surrounding whitespace", Code: CodeInvalid})
		return
	}
	if identity == "" {
		var key [24]byte
		if _, err := rand.Read(key[:]); err != nil {
			respond(w, http.StatusServiceUnavailable, Refusal{Error: "the message could not be queued", Code: CodeInternal})
			return
		}
		identity = hex.EncodeToString(key[:])
	}
	req.Time = req.Time.UTC().Truncate(time.Microsecond)
	raw, err := json.Marshal(req)
	if err != nil {
		respond(w, http.StatusBadRequest, Refusal{Error: "the message could not be encoded", Code: CodeInvalid})
		return
	}
	receipt, err := queue.Accept(r.Context(), agent, identity, raw)
	if err != nil {
		switch {
		case errors.Is(err, inbox.ErrConflict):
			respond(w, http.StatusConflict, Refusal{Error: "the acceptance identity holds another request", Code: "identity_conflict"})
		case errors.Is(err, inbox.ErrExpired):
			respond(w, http.StatusGone, Refusal{Error: "the acceptance identity expired", Code: "expired"})
		default:
			status, code := statusOf(err)
			if status == http.StatusInternalServerError {
				status = http.StatusServiceUnavailable
			}
			respond(w, status, Refusal{Error: "the message could not be queued", Code: code})
		}
		return
	}
	c.last.Store(time.Now().UnixNano())
	w.Header().Set("Location", connector.HookPath(c.source)+"/receipts/"+receipt.ID)
	respond(w, http.StatusAccepted, Accepted{Status: Queued, Receipt: &receipt})
}

func (c *Connector) receipt(w http.ResponseWriter, r *http.Request, queue connector.Acceptance, agent string) {
	id := strings.TrimPrefix(r.URL.Path, connector.HookPath(c.source)+"/receipts/")
	record, err := queue.Lookup(r.Context(), agent, id)
	switch {
	case errors.Is(err, inbox.ErrNotFound):
		respond(w, http.StatusNotFound, Refusal{Error: "receipt not found", Code: "not_found"})
	case err != nil:
		respond(w, http.StatusServiceUnavailable, Refusal{Error: "receipt lookup unavailable", Code: CodeInternal})
	default:
		respond(w, http.StatusOK, ReceiptStatus{Receipt: record.Receipt, Status: record.Outcome.Status, Code: record.Outcome.Code, EventID: record.Outcome.Reference})
	}
}

// ReplayAccepted preserves conversation revision and permanent deletion rules.
// It runs inside the caller's replay transaction and does not acknowledge locally.
func (c *Connector) ReplayAccepted(ctx context.Context, sink connector.Sink, agent string, raw []byte) (inbox.Outcome, error) {
	if err := c.validateAccepted(agent, raw); err != nil {
		return inbox.Outcome{}, err
	}
	var req Request
	if err := json.Unmarshal(raw, &req); err != nil {
		return inbox.Outcome{}, fmt.Errorf("decoding conversation replay: %w", err)
	}
	ev, outcome, err := c.store(ctx, sink, agent, req)
	if errors.Is(err, ErrDeleted) {
		return inbox.Outcome{Status: inbox.Terminal, Code: "deleted"}, nil
	}
	if err != nil {
		return inbox.Outcome{}, err
	}
	return inbox.Outcome{Status: inbox.Committed, Code: string(outcome), Reference: ev.ID}, nil
}
