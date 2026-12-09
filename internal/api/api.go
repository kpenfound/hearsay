// Package api is Hearsay's HTTP service: the hooks agents post records to,
// and the calls agents and the owner read with.
package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/httpserver"
	"github.com/kpenfound/hearsay/internal/store"
	"github.com/kpenfound/hearsay/internal/tailnet"
	"github.com/kpenfound/hearsay/internal/telemetry"
	"github.com/kpenfound/hearsay/internal/version"
)

// Deps is what the service runs on.
type Deps struct {
	Store *store.Store
	// Tokens is the owner's and every agent's token, by actor name.
	Tokens map[string]string
	Spans  telemetry.Sink
	// Ready reports whether the service can serve, for /readyz.
	Ready func(context.Context) error
	// Listener, when set, is served instead of opening listen.api.
	Listener net.Listener
	// Tailnet, when set, also serves the API on the owner's tailnet.
	Tailnet *tailnet.Node
}

// Actor is an authenticated caller: the owner, or one agent with the
// sources it may read and post to.
type Actor struct {
	Name  string
	Owner bool
	Reads []string
	Posts []string
}

// Server serves the hooks and the calls.
type Server struct {
	cfg    config.Config
	store  *store.Store
	spans  telemetry.Sink
	ready  func(context.Context) error
	actors map[[sha256.Size]byte]Actor
	calls  []call
}

// New builds the service's handler state from the configuration.
func New(cfg config.Config, deps Deps) (*Server, error) {
	s := &Server{cfg: cfg, store: deps.Store, spans: deps.Spans, ready: deps.Ready, actors: map[[sha256.Size]byte]Actor{}}
	if s.spans == nil {
		s.spans = telemetry.Discard
	}
	all := cfg.SourceNames()
	for name, token := range deps.Tokens {
		actor := Actor{Name: name, Owner: name == config.OwnerName, Reads: all, Posts: all}
		if !actor.Owner {
			agent, ok := cfg.Agents[name]
			if !ok {
				return nil, fmt.Errorf("a token was given for %q, which is not a configured agent", name)
			}
			actor.Reads, actor.Posts = slices.Clone(agent.Reads), slices.Clone(agent.Posts)
		}
		s.actors[sha256.Sum256([]byte(token))] = actor
	}
	if len(s.actors) != len(cfg.Agents)+1 {
		return nil, errors.New("the owner and every agent need a token")
	}
	s.calls = s.callTable()
	return s, nil
}

// Handler is every route the service serves.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.ready != nil {
			if err := s.ready(r.Context()); err != nil {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unready"})
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "version": version.Info().Version})
	})
	mux.HandleFunc("GET /v1/calls", s.listCalls)
	mux.HandleFunc("POST /v1/{call}", s.serveCall)
	mux.HandleFunc("POST /hooks/{source}", s.serveHook)
	return mux
}

// Run serves the API until ctx is done.
func Run(ctx context.Context, cfg config.Config, deps Deps) error {
	server, err := New(cfg, deps)
	if err != nil {
		return err
	}
	listener := deps.Listener
	if listener == nil {
		listener, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Listen.API)
		if err != nil {
			return fmt.Errorf("listening on %s: %w", cfg.Listen.API, err)
		}
	}
	handler := server.Handler()
	log := telemetry.Logger(ctx)
	log.InfoContext(ctx, "api listening", "address", listener.Addr().String(), "sources", len(cfg.Sources), "agents", len(cfg.Agents),
		"tailnet", cfg.Listen.Tailnet)
	var wg sync.WaitGroup
	if deps.Tailnet != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deps.Tailnet.Run(ctx, log, handler)
		}()
	}
	err = httpserver.Serve(ctx, &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return context.WithoutCancel(ctx) }}, listener)
	wg.Wait()
	return err
}

func refuse(status int, code, format string, args ...any) *client.Error {
	return &client.Error{Status: status, Code: code, Message: fmt.Sprintf(format, args...)}
}

var errInternal = refuse(http.StatusInternalServerError, client.CodeInternal, "the request failed; the service log says why")

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		status, body = http.StatusInternalServerError, []byte(`{"error":"the answer could not be encoded","code":"internal"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func (s *Server) authenticate(r *http.Request) (actor Actor, as string, refusal *client.Error) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 || len(values[0]) < 8 || !strings.EqualFold(values[0][:7], "Bearer ") {
		return Actor{}, "", refuse(http.StatusUnauthorized, client.CodeUnauthorized, "send your token as Authorization: Bearer")
	}
	actor, ok := s.actors[sha256.Sum256([]byte(values[0][7:]))]
	if !ok {
		return Actor{}, "", refuse(http.StatusUnauthorized, client.CodeUnauthorized, "the token is not one this service knows")
	}
	as = strings.TrimSpace(r.Header.Get(client.HeaderAs))
	if as == "" {
		return actor, "", nil
	}
	if !actor.Owner {
		return Actor{}, "", refuse(http.StatusForbidden, client.CodeForbidden, "only the owner may read as an agent")
	}
	agent, ok := s.cfg.Agents[as]
	if !ok {
		return Actor{}, "", refuse(http.StatusBadRequest, client.CodeInvalid, "%q is not a configured agent", as)
	}
	return Actor{Name: actor.Name, Reads: agent.Reads}, as, nil
}

type scoped struct {
	id      string
	scope   store.Scope
	sources []string
}

func (s *Server) scope(actor Actor, id string) (scoped, *client.Error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return scoped{sources: actor.Reads}, nil
	}
	sc := store.Scope{Source: id}
	if _, isSource := s.cfg.Sources[id]; !isSource {
		parsed, ok := store.ParseEntity(id)
		if !ok {
			return scoped{}, refuse(http.StatusBadRequest, client.CodeInvalid, "scope is a source name or the entity id of a project or workstream")
		}
		sc = parsed
	}
	if !slices.Contains(actor.Reads, sc.Source) {
		return scoped{}, refuse(http.StatusNotFound, client.CodeNotFound, "nothing is held for that scope")
	}
	return scoped{id: id, scope: sc, sources: []string{sc.Source}}, nil
}

func (s *Server) emit(r *http.Request, name string, started time.Time, attrs map[string]string) {
	trace := telemetry.ParseTrace(r.Header.Get(telemetry.TraceHeader))
	if c := r.Header.Get(client.HeaderClient); c != "" && len(c) <= 64 {
		attrs["hearsay.client"] = c
	}
	s.spans.Emit(telemetry.Span{Name: name, Trace: trace, ID: telemetry.NewID(8), Start: started, End: time.Now(), Attributes: attrs})
}

func hostOf(raw string) string {
	rest := raw
	if _, after, ok := strings.Cut(raw, "://"); ok {
		rest = after
	}
	host, _, _ := strings.Cut(rest, "/")
	return host
}
