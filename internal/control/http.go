package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

const endpoint = "/private/v1"
const maxResponse = 16 << 20

// Private protocol refusals do not expose payloads or credentials.
var (
	ErrUnauthorized = errors.New("private control authentication refused")
	ErrMismatch     = errors.New("private control protocol or deployment mismatch")
)

// Access gives a credential either trusted service access or one producer's acceptance scope.
type Access struct {
	Service bool
	Owner   string
}

// ServerOptions configures a private handler; credentials must never appear on public routes.
type ServerOptions struct {
	Identity        Identity
	Credentials     map[string]Access
	Backend         inbox.Backend
	MaxRequestBytes int64
}

type request struct {
	Commit    inbox.CommitRequest  `json:"commit,omitempty"`
	Permit    inbox.CommitPermit   `json:"permit,omitempty"`
	Operation string               `json:"operation"`
	Append    inbox.AppendRequest  `json:"append,omitempty"`
	Batch     inbox.Batch          `json:"batch,omitempty"`
	Outcome   inbox.OutcomeRequest `json:"outcome,omitempty"`
	Owner     string               `json:"owner,omitempty"`
	Receipt   string               `json:"receipt,omitempty"`
	Key       string               `json:"key,omitempty"`
	Namespace string               `json:"namespace,omitempty"`
	Cutoff    uint64               `json:"cutoff,omitempty"`
	After     uint64               `json:"after,omitempty"`
	Limit     int                  `json:"limit,omitempty"`
	Now       time.Time            `json:"now,omitempty"`
}

type response struct {
	Value json.RawMessage `json:"value,omitempty"`
	Error string          `json:"error,omitempty"`
}

type credential struct {
	hash   [32]byte
	access Access
}

type handler struct {
	opts        ServerOptions
	credentials []credential
}

// NewHandler builds an authenticated, bounded private surface without opening Postgres.
func NewHandler(opts ServerOptions) (http.Handler, error) {
	if opts.Backend == nil || opts.Identity.Deployment == "" || opts.Identity.ConfigDigest == "" ||
		len(opts.Credentials) == 0 || opts.MaxRequestBytes < 1024 || opts.MaxRequestBytes > maxResponse {
		return nil, fmt.Errorf("configuring private control: %w", inbox.ErrInvalid)
	}
	h := &handler{opts: opts}
	for token, access := range opts.Credentials {
		if len(token) < 32 || (!access.Service && access.Owner == "") {
			return nil, fmt.Errorf("configuring private credentials: %w", inbox.ErrInvalid)
		}
		h.credentials = append(h.credentials, credential{hash: sha256.Sum256([]byte(token)), access: access})
	}
	return h, nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	access, ok := h.authenticate(r)
	if !ok {
		writeError(w, ErrUnauthorized)
		return
	}
	if r.Header.Get("X-Hearsay-Protocol") != ProtocolVersion ||
		r.Header.Get("X-Hearsay-Deployment") != h.opts.Identity.Deployment ||
		r.Header.Get("X-Hearsay-Config") != h.opts.Identity.ConfigDigest {
		writeError(w, ErrMismatch)
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != endpoint {
		writeError(w, inbox.ErrInvalid)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.opts.MaxRequestBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req request
	if err := dec.Decode(&req); err != nil {
		writeError(w, inbox.ErrInvalid)
		return
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		writeError(w, inbox.ErrInvalid)
		return
	}
	if !access.Service {
		switch req.Operation {
		case "append":
			if req.Append.Owner != access.Owner {
				writeError(w, ErrUnauthorized)
				return
			}
		case "lookup":
			if req.Owner != access.Owner {
				writeError(w, inbox.ErrNotFound)
				return
			}
		default:
			writeError(w, ErrUnauthorized)
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	value, err := dispatch(ctx, h.opts.Backend, req)
	if err != nil {
		writeError(w, err)
		return
	}
	data, err := json.Marshal(value)
	if err != nil {
		writeError(w, inbox.ErrStorage)
		return
	}
	_ = json.NewEncoder(w).Encode(response{Value: data})
}

func (h *handler) authenticate(r *http.Request) (Access, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return Access{}, false
	}
	hash := sha256.Sum256([]byte(token))
	for _, c := range h.credentials {
		if subtle.ConstantTimeCompare(hash[:], c.hash[:]) == 1 {
			return c.access, true
		}
	}
	return Access{}, false
}

func dispatch(ctx context.Context, b inbox.Backend, r request) (any, error) {
	switch r.Operation {
	case "append":
		return b.Append(ctx, r.Append)
	case "accept":
		return b.Accept(ctx, r.Batch)
	case "cutoff":
		return b.CaptureCutoff(ctx, r.Key)
	case "pending":
		return b.PendingThrough(ctx, r.Cutoff, r.After, r.Limit)
	case "outcome":
		return nil, b.RecordOutcome(ctx, r.Outcome)
	case "lookup":
		return b.LookupReceipt(ctx, r.Owner, r.Receipt)
	case "state":
		return b.LoadState(ctx, r.Namespace, r.Key)
	case "wait":
		return b.WaitState(ctx, r.Namespace, r.Key, r.After)
	case "commit_reserve":
		return b.ReserveCommit(ctx, r.Commit)
	case "commit_validate":
		return nil, b.ValidateCommit(ctx, r.Permit)
	case "commit_release":
		return nil, b.ReleaseCommit(ctx, r.Permit)
	case "fence":
		return b.AcquireFence(ctx, r.Key)
	case "compact":
		return b.Compact(ctx, r.Batch, r.Cutoff)
	case "prune":
		return b.Prune(ctx, r.Now)
	case "stats":
		return b.Stats(ctx)
	default:
		return nil, inbox.ErrInvalid
	}
}

func writeError(w http.ResponseWriter, err error) {
	code, status := "storage", http.StatusServiceUnavailable
	for _, pair := range []struct {
		err    error
		code   string
		status int
	}{
		{ErrUnauthorized, "unauthorized", http.StatusUnauthorized},
		{ErrMismatch, "mismatch", http.StatusConflict},
		{inbox.ErrInvalid, "invalid", http.StatusBadRequest},
		{inbox.ErrNotFound, "not_found", http.StatusNotFound},
		{inbox.ErrExpired, "expired", http.StatusGone},
		{inbox.ErrConflict, "conflict", http.StatusConflict},
		{inbox.ErrRecovery, "recovery", http.StatusServiceUnavailable},
		{inbox.ErrFenced, "fenced", http.StatusConflict},
		{inbox.ErrCapacity, "capacity", http.StatusTooManyRequests},
		{context.Canceled, "canceled", http.StatusRequestTimeout},
		{context.DeadlineExceeded, "deadline", http.StatusRequestTimeout},
	} {
		if errors.Is(err, pair.err) {
			code, status = pair.code, pair.status
			break
		}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(response{Error: code})
}

// Client is a database-free authenticated client of the sole durable owner.
type Client struct {
	base     string
	token    string
	identity Identity
	http     *http.Client
}

// NewClient configures private connectivity. Plain HTTP requires a trusted private network.
func NewClient(base, token string, identity Identity) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u == nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") ||
		len(token) < 32 || identity.Deployment == "" || identity.ConfigDigest == "" {
		return nil, fmt.Errorf("configuring private client: %w", inbox.ErrInvalid)
	}
	return &Client{base: strings.TrimRight(base, "/"), token: token, identity: identity, http: &http.Client{
		Timeout:       40 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) call(ctx context.Context, req request, out any) error {
	data, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("encoding private request: %w", err)
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("building private request: %w", err)
	}
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Hearsay-Protocol", ProtocolVersion)
	r.Header.Set("X-Hearsay-Deployment", c.identity.Deployment)
	r.Header.Set("X-Hearsay-Config", c.identity.ConfigDigest)
	resp, err := c.http.Do(r)
	if err != nil {
		return fmt.Errorf("calling private owner (retry the same identity if acceptance is unknown): %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var result response
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponse)).Decode(&result); err != nil {
		return fmt.Errorf("decoding private response (acceptance may have committed): %w", err)
	}
	if result.Error != "" {
		codes := map[string]error{
			"unauthorized": ErrUnauthorized, "mismatch": ErrMismatch, "invalid": inbox.ErrInvalid,
			"not_found": inbox.ErrNotFound, "expired": inbox.ErrExpired, "conflict": inbox.ErrConflict,
			"recovery": inbox.ErrRecovery, "fenced": inbox.ErrFenced, "capacity": inbox.ErrCapacity, "storage": inbox.ErrStorage,
			"canceled": context.Canceled, "deadline": context.DeadlineExceeded,
		}
		e, ok := codes[result.Error]
		if !ok {
			e = inbox.ErrStorage
		}
		return fmt.Errorf("private operation %s: %w", req.Operation, e)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("private response status %d: %w", resp.StatusCode, inbox.ErrStorage)
	}
	if out != nil {
		if err := json.Unmarshal(result.Value, out); err != nil {
			return fmt.Errorf("decoding private result: %w", err)
		}
	}
	return nil
}

// Serve owns the listener and all HTTP goroutines until cancellation or failure.
func Serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 35 * time.Second,
		WriteTimeout: 35 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	var serveErr error
	finished := false
	select {
	case serveErr = <-done:
		finished = true
	case <-ctx.Done():
	}
	cancel()
	closing, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	shutdownErr := server.Shutdown(closing)
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}
	if !finished {
		serveErr = <-done
	}
	if err := errors.Join(serveErr, shutdownErr); err != nil {
		return fmt.Errorf("serving private control: %w", err)
	}
	return nil
}
