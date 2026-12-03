// Package distiller turns L0 events into L1 documents. It is a stateless,
// parallel, retryable worker on the `distill` model tier: every job
// it runs can be run again, and re-running one for a conversation produces the
// same document.
//
// It is two loops over one database. The pump reads the L0 change feed and
// enqueues a `distill` job for the document each event belongs to; the worker
// claims those jobs and distils. They are separate because events arrive in
// bursts and documents do not: the queue debounces each document, waiting for
// --distill-quiet without further events, capped by --distill-max-delay from
// its first enqueue. A burst then costs one model call. Zero Quiet keeps
// ordinary pending-job deduplication. An agent's session, turn and tool
// call and next action events belong to no document and are never distilled: they are
// provenance, not team knowledge.
//
// The model writes each document's body; Jev answers the outcome questions and
// code decides the outcome from them (README.md). Both are required.
//
// What a document is, and what may be stored in one, is internal/l1's. What
// this package owns is the prompts, the schema an answer has to satisfy, the
// outcome questions, and the loops.
// Health probes are served on :8082 by default; readiness checks the database
// and schema.
package distiller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// Name is the subcommand this service runs as.
const Name = "distiller"

// DefaultListen is where distiller serves health probes.
const DefaultListen = ":8082"

// JobKindName is the queue kind this service consumes. It is a contract with
// whatever enqueues one, and with an operator reading `queue_job`.
const JobKindName = "distill"

// DefaultConcurrency is how many documents one process distils at once.
const DefaultConcurrency = 4

// JobKind is the kind both ends of a distill job share. Distill jobs are not
// serialized: a burst of events on one document is handled by the queue's
// per-target debounce and deduplication.
func JobKind() queue.Kind { return queue.Kind{Name: JobKindName} }

// Deps are what the process builds and hands to [Run].
type Deps struct {
	// Control is the authenticated private durable boundary; only connectors opens storage.
	Control inbox.Backend
	// Listener is an optional pre-bound probe listener, useful in tests.
	Listener net.Listener
	// Listen is the probe address when Listener is nil; empty uses DefaultListen.
	Listen string
	// Pool is the database. The caller owns it and closes it.
	Pool *pgxpool.Pool
	// LLM is the model tier registry. The distiller resolves the `distill`
	// tier at startup, so a configuration that names none is a startup
	// failure. A nil registry is a process given no configuration: it starts,
	// says there is nothing to distil, and waits to be stopped.
	LLM llm.Registry
	// Judgments is Jev, which decides every document's outcome. It is
	// required whenever LLM is set. Readiness reports it without depending on
	// it.
	Judgments llm.Judgments
	// Pump tunes the feed reader. The zero value is the defaults.
	Pump PumpOptions
	// Concurrency is how many jobs this process runs at once. Zero is
	// [DefaultConcurrency].
	Concurrency int
}

// Run works the queue and reads the feed until ctx is cancelled, and returns
// nil when it stops that way.
//
// The two loops stop together: a process running one of them is not doing the
// job — a pump with no worker fills the queue, and a worker with no pump runs
// dry — so the first to return stops the other, the way `hearsay all` treats
// the four services.
func Run(ctx context.Context, cfg *config.Config, deps Deps) error {
	if deps.Control == nil {
		backend, _, err := service.OpenControl(ctx, cfg, false)
		if err != nil {
			return err
		}
		deps.Control = backend
	}

	if deps.Pool == nil {
		return errors.New("the distiller needs a database: pass --database-url or set HEARSAY_DATABASE_URL")
	}
	addr := deps.Listen
	if addr == "" {
		addr = DefaultListen
	}
	probes := func(ctx context.Context) error {
		return service.RunProbes(ctx, Name, addr, deps.Listener, deps.Pool, deps.Judgments)
	}
	if deps.LLM == nil {
		log := telemetry.Logger(ctx)
		log.WarnContext(ctx, "no model tiers: nothing is distilled, pass --config")
		if err := probes(ctx); err != nil {
			return err
		}
		log.InfoContext(ctx, "distiller stopped")
		return nil
	}
	distiller, err := New(deps.Pool, deps.LLM, deps.Judgments, cfg)
	if err != nil {
		return err
	}
	concurrency := deps.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	worker, err := queue.NewWorker(deps.Pool, queue.Config{
		Kind:        JobKind(),
		Concurrency: concurrency,
	}, distiller.Handle)
	if err != nil {
		return err
	}
	pump := NewPump(deps.Pool, deps.Pump)

	log := telemetry.Logger(ctx)
	log.InfoContext(ctx, "distiller started",
		"concurrency", concurrency, "config_digest", cfg.Repo.Digest,
		"embedding", distiller.embedder != nil)
	if distiller.embedder == nil {
		log.WarnContext(ctx, "no embed tier: documents are not embedded and search runs on full text alone")
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	loops := map[string]func(context.Context) error{
		"probes": probes,
		"pump":   pump.Run,
		"worker": worker.Run,
	}
	errs := make([]error, 0, len(loops))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, loop := range loops {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer stop()
			if err := loop(ctx); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("%s: %w", name, err))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
