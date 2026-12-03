package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// Queued acknowledges durable local acceptance.
type Queued struct {
	Status  string        `json:"status"`
	Receipt inbox.Receipt `json:"receipt"`
}

// ReceiptStatus contains only safe outcome metadata.
type ReceiptStatus struct {
	Receipt inbox.Receipt `json:"receipt"`
	inbox.Outcome
}

// Queue binds request validation and caller isolation to a source's handler.
func Queue[T any](opts Options[T], source, kind string, factory connector.AcceptanceFactory, check func(string, T) error) http.Handler {
	opts.Source = source
	opts.Queue = factory(source, kind, func(caller string, raw []byte) error {
		req, err := Decode[T](raw)
		if err != nil {
			return err
		}
		return check(caller, req)
	})
	return Handler(opts)
}

// Decode validates the strict queued JSON request shape.
func Decode[T any](raw []byte) (T, error) {
	var req T
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return req, fmt.Errorf("decoding source request: %w", ErrBadRequest)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return req, fmt.Errorf("decoding source request: %w", ErrBadRequest)
	}
	if trimmed := bytes.TrimSpace(raw); len(trimmed) == 0 || trimmed[0] != '{' {
		return req, fmt.Errorf("decoding source request: %w", ErrBadRequest)
	}
	return req, nil
}

// Replay applies the source's existing synchronous processor in the replay transaction.
func Replay[T any](ctx context.Context, caller string, raw []byte, process func(context.Context, string, T) (Result, error)) (inbox.Outcome, error) {
	req, err := Decode[T](raw)
	if err != nil {
		return inbox.Outcome{}, err
	}
	res, err := process(ctx, caller, req)
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrForbidden) || errors.Is(err, ErrBadRequest) {
		return inbox.Outcome{Status: inbox.Terminal, Code: "refused"}, nil
	}
	if err != nil {
		return inbox.Outcome{}, err
	}
	code := "stored"
	if res.NoContent {
		code = "unchanged"
	}
	return inbox.Outcome{Status: inbox.Committed, Code: code, Reference: res.Event.ID}, nil
}
