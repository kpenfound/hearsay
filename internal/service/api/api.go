// Package api serves the read, assert and decide API over MCP and HTTP: bundle
// assembly, the handles a consumer follows, `watch`, the audit trail, `assert`,
// through which an agent proposes a stance as an L0 `assertion` event, and
// `decide`, through which a person (with an agent carrying it, if one does)
// ratifies, demotes or undoes a stance in the gesture ledger. Reads are
// structured lookups, and nothing here asks a model to generate anything: the
// one model call a read makes is `search` embedding the query it was given, on
// the `embed` tier (internal/l1).
//
// Both interfaces are thin over one call layer, [Calls]: a call takes the
// caller, a name and JSON arguments, and returns the bytes that are served. HTTP
// serves them as the response body of `POST /v1/<call>`; MCP serves them as the
// text of a tools/call result at `/mcp`. There is one encoding and it is not the
// interface's, which is what makes the same request byte-identical over both.
//
// Both interfaces authenticate the person named in [PrincipalHeader] with a
// bearer token. When [AgentHeader] names an agent, that agent's token is also
// required. Authentication precedes the shared call layer. Failures of
// authentication, request size, session and reach resolution happen before a
// call is dispatched and are the same for every call: a status and a
// `{"error": message}` body with no reason code. Only `decide`, `delete`,
// `coverage` and a refused `search` window document their refusals, with a
// `code` beside the message ([Error.Code]).
// An authenticated agent may name its session in [SessionHeader]; the call
// layer links audits and assertions to its artifact.
//
// Every call runs within the caller's effective reach (docs/design.md#access-control):
// the person's configured scopes and the agent's, each covering everything
// `part_of` it, intersected and capped by the agent's class. An observer reaches
// its scopes; a worker or an orchestrator the code entities the pull requests
// about them touch as well; a steward whatever the person reaches. A document
// is in reach when it is about an entity in reach, an L0 event when a document
// built from its artifact is, and a topic or a stance when what it rests on is;
// `resolve` serves only entities in reach. What is out of reach is answered as
// what does not exist — the same not-found body, and for `get_bundle` the
// bundle an unknown scope gets — so handles fail closed. Reach narrows what is
// relevant; the source access lists still decide what may be seen inside it.
// Each bundle's audit record names the agent's class and counts what reach
// withheld apart from what the access lists did.
//
// `watch` is how a consumer learns something changed without polling bundles:
// a long poll with an opaque cursor over the L0 change feed, returning the
// events on a scope from completed windows, as handles with no content.
// Bounded local histories retain authorized scope/filter and cursor ranges;
// misses use authoritative catch-up through the completed feed boundary.
// A person may watch, and an agent of class orchestrator or
// above. What it delivers is filtered by the access lists and the reach as
// every read is, and what it withholds leaves no trace: the cursor passes it
// and nothing in the response carries a position. Hearsay's own audit events,
// and whatever is never distilled, never notify. A waiting watch holds no
// database connection or poll, and ends when its request is cancelled or the
// server stops. Private generation and authorization subscriptions wake local
// waiters across separate service processes.
//
// Beside the calls, the API is the Discord interaction adapter
// ([Interactions]): for a Discord source that configures its application and is
// not read-only, it answers `/hearsay pin` and `/hearsay merge` on
// [DiscordPath], applying them through the shared applier ([l2.Commands]), and
// registers the two commands at startup.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector/discord"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/tailnet"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// Name is the subcommand this service runs as.
const Name = "api"

// DefaultListen is where the API serves when nothing says otherwise.
const DefaultListen = ":8080"

// MaxRequest is the largest request body the API reads. A call's arguments are
// a scope, an id or a query: kilobytes, not megabytes.
const MaxRequest = 1 << 20

const shutdownGrace = 5 * time.Second

// Deps are the dependencies the process builds and hands to Run.
type Deps struct {
	// Readiness receives local stage and dependency reports. Nil creates one for this run.
	Readiness *service.Readiness
	// Control is the authenticated private durable boundary; only connectors opens storage.
	Control inbox.Backend
	// Pool is the database. The caller owns it and closes it.
	Pool *pgxpool.Pool
	// LLM is the model tier registry; the API uses the `embed` tier alone, for
	// search, and runs full-text search without it. Nil is a process given no
	// configuration.
	LLM llm.Registry
	// Listener is what the API is served on. Nil is a listener on Listen.
	Listener net.Listener
	// Listen is the address to serve on when Listener is nil. Empty is
	// [DefaultListen].
	Listen string
	// Tailnet, when set, serves the same handler on the owner's tailnet too,
	// through an embedded Tailscale node, beside Listener. Its failure is
	// logged and retried, and never stops the API. Nil serves only Listener.
	Tailnet *tailnet.Node
	// Discord are the Discord applications whose slash commands the API
	// answers on [DiscordPath] ([Interactions]); none is a process that takes
	// no commands.
	Discord []*discord.App
}

// Run serves the API until ctx is cancelled, and returns nil when it stops that
// way.
func Run(ctx context.Context, cfg *config.Config, deps Deps) error {
	if deps.Control == nil {
		backend, _, err := service.OpenControl(ctx, cfg, false)
		if err != nil {
			return err
		}
		deps.Control = backend
	}

	if deps.Pool == nil {
		return errors.New("the API needs a database: pass --database-url or set HEARSAY_DATABASE_URL")
	}
	local, stopReadiness, err := service.InitializeReadiness(ctx, deps.Pool, deps.Control, cfg.Control, deps.Readiness)
	if err != nil {
		return err
	}
	defer stopReadiness()
	ctx = service.WithReadiness(db.WithWake(ctx, db.Demand), local)

	log := telemetry.Logger(ctx)
	embedder, err := embedTier(deps.LLM)
	if err != nil {
		return err
	}
	calls, err := NewCalls(deps.Pool, cfg.Repo, embedder)
	if err != nil {
		return err
	}
	if err := calls.WithAuthorization(ctx, deps.Control); err != nil {
		return err
	}
	if err := calls.EnableReadProjections(ctx); err != nil {
		return err
	}
	if err := calls.EnableWatchProjections(ctx); err != nil {
		return err
	}
	ctx, stopReads := context.WithCancel(ctx)
	defer stopReads()
	listener := deps.Listener
	if listener == nil {
		addr := deps.Listen
		if addr == "" {
			addr = DefaultListen
		}
		var lc net.ListenConfig
		if listener, err = lc.Listen(ctx, "tcp", addr); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("listening on %s: %w", addr, err)
		}
	}
	handler := Handler(calls, deps.Pool, local)
	var interactions *Interactions
	if len(deps.Discord) > 0 {
		if interactions, err = NewInteractions(deps.Pool, cfg.Repo, deps.Discord...); err != nil {
			return err
		}
		interactions.invalidateContent = calls.invalidateContent
		mux := http.NewServeMux()
		mux.Handle("/", handler)
		mux.Handle("POST "+DiscordPath("{source}"), interactions)
		handler = mux
	}
	opening := &openingConnections{pending: map[net.Conn]struct{}{}}
	server := &http.Server{
		ConnState:         opening.observe,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,

		BaseContext: func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}

	server.RegisterOnShutdown(calls.stopWatches)
	log.InfoContext(ctx, "api started", "listen", listener.Addr().String(), "config_digest", cfg.Repo.Digest,
		"embedding", embedder != nil)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		calls.runReadProjectionService(ctx, local)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		runProjectionService(ctx, "watch", calls.RunWatchProjections, calls.EnableWatchProjections, calls.watches.clear, local.WatchProjectionResult)
	}()
	if deps.Tailnet != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deps.Tailnet.Run(ctx, log, handler)
		}()
	}
	if interactions != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			interactions.Register(ctx)
		}()
	}
	done := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	select {
	case err = <-done:
	case <-ctx.Done():
		grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
		err = opening.shutdown(grace, server)
		cancel()
		err = errors.Join(err, <-done)
	}
	if interactions != nil {
		interactions.Stop()
	}
	stopReads()
	wg.Wait()
	log.InfoContext(ctx, "api stopped")
	return err
}

func embedTier(registry llm.Registry) (l1.Embedder, error) {
	if registry == nil {
		return nil, nil
	}
	embedder, err := registry.Embedder()
	if errors.Is(err, llm.ErrTierNotConfigured) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := llm.CheckDimensions(embedder, l1.EmbeddingDimensions); err != nil {
		return nil, err
	}
	return embedder, nil
}

// Handler is the API's HTTP surface: the calls over HTTP and over MCP, and the
// two endpoints every service has. Readiness uses supplied local status.
// A caller without status is responsible for initialization before serving.
func Handler(calls *Calls, pool *pgxpool.Pool, local ...*service.Readiness) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/{call}", func(w http.ResponseWriter, r *http.Request) {
		caller, authErr := calls.auth.authenticate(r.Header)
		if authErr != nil {
			writeError(w, authErr)
			return
		}
		args, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequest))
		if err != nil {
			writeError(w, fail(http.StatusRequestEntityTooLarge, "the request body is over %d bytes", MaxRequest))
			return
		}
		err = calls.Deliver(r.Context(), caller, r.PathValue("call"), args, func(body []byte) error {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(body); err != nil {
				return err
			}
			return flushResponse(w)
		})
		if err != nil && !errors.Is(err, errDelivery) {
			writeError(w, asError(err))
			return
		}
	})
	mux.HandleFunc("GET /v1/", func(w http.ResponseWriter, r *http.Request) {
		if strings.Trim(r.URL.Path, "/") != "v1" {
			writeError(w, fail(http.StatusMethodNotAllowed, "a call is a POST"))
			return
		}
		body, _ := json.Marshal(struct {
			Tools []Tool `json:"tools"`
		}{Tools()})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	mux.Handle("/mcp", MCP(calls))
	mux.HandleFunc("GET /v1/read-status", func(w http.ResponseWriter, r *http.Request) {
		if _, err := calls.auth.authenticate(r.Header); err != nil {
			writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(calls.ReadProjectionStatus())
	})
	mux.HandleFunc("GET /v1/watch-status", func(w http.ResponseWriter, r *http.Request) {
		if _, err := calls.auth.authenticate(r.Header); err != nil {
			writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(calls.WatchProjectionStatus())
	})
	if len(local) > 0 {
		service.RegisterLocalProbes(mux, pool, local[0])
	} else {
		service.RegisterProbes(mux, pool)
	}
	return mux
}

func asError(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return errInternal
}

func writeError(w http.ResponseWriter, e *Error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_, _ = w.Write(ErrorBody(e))
}
