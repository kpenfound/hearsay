# internal/service

The four processes, one subpackage each:

| Package | Subcommand | Does |
|---|---|---|
| `connectors` | `hearsay connectors` | Hosts source connectors. Writes L0, and applies the chat commands they receive through `l2.Commands`. Serves their webhooks and its health. |
| `distiller` | `hearsay distiller` | L0 to L1. Stateless, parallel, retryable. |
| `assertworker` | `hearsay assert-worker` | L1 to L2. Serialized per scope. |
| `api` | `hearsay api` | Bundle assembly, MCP and HTTP, audit. |

Every one of them exposes the same entry point:

```go
func Run(ctx context.Context, cfg *config.Config, deps Deps) error
```

`Run` blocks until its context is cancelled or the service fails, and it must
return promptly when cancelled: `hearsay all` composes all four in one process,
so a service that leaks a goroutine or blocks on shutdown hangs local
development. There is a test for that; keep it passing.

**Belongs here:** wiring and the run loop — building the service from its
dependencies, the job handlers it owns, its prompts, and its HTTP surface.

**Does not belong here:** the layer logic itself. A service calls `internal/l0`,
`internal/l1`, `internal/l2`, `internal/bundle` and `internal/queue`; it does
not reimplement them. A service package should stay thin enough that the
interesting code is testable without starting a process.

All four services expose health endpoints. `connectors` and `api` also have application HTTP surfaces: a push
connector's handler has to be reachable, the API is one, and every service has
`/healthz` and `/readyz`. The paths under `/hooks/` are the
connector runtime's and are mounted from it; `/v1/` and `/mcp` are the API's
call layer, served twice; the two health endpoints are each service's own. The API and workers share the database/schema probe:

- `/healthz` is 200 while the process is up, and nothing else. It answers "is
  this container alive", so it must not depend on anything that can be slow.
- `/readyz` is "can this process do its job": the database reachable, its
  schema acceptable to this binary — one query, not a ping, because
  that is what turns the version check into a deployment that stops rather than
  one that half-works — and the credentials present, which for a connector is
  discharged at startup. It is 503 when the answer is no. Its body carries ids,
  statuses and fixed sentences: readiness is served more widely than L0, so
  nothing a source or Postgres said goes in it.

The API keeps a bounded, per-process cache of encoded bundles. Its key includes
the caller, scope, directive and a committed revision of non-audit L0 events
and L1/L2 writes. Every response still appends its own audit event; a restart
clears the cache along with the loaded configuration and grants.

The four subcommand names are a contract with the Dagger module and the
deployment manifests. `hearsay all` is a development convenience and is never a
deployment target. It is built on `RunAll`, which stops on the first *return* rather than the
first *error*, and reports every error.

Each subpackage describes its responsibility in its package comment. The
distiller also has a README for segmentation and outcome rules.

`OpenControl` builds the connectors-owned durable host or an authenticated private
client. Only connectors opens the retained directory. Its run loop owns the
private listener alongside the public source runtime; cancellation stops both
before releasing storage. Other service dependency structs carry the same
`inbox.Backend` interface, and development all-mode supplies one owner to all
four. Direct callers injecting their dependencies may leave control mode empty;
the CLI always selects an owner or client role. The private boundary and retained
storage requirements are in [the control package](../control/README.md).

Conversation HTTP ingestion uses the shared `connector.Acceptance` contract over
that backend. A valid request returns a queued receipt only after the local
commit; authenticated receipt lookup uses the same local boundary. Source
validation runs before acceptance. Missing or failed durable storage refuses a
valid post rather than writing directly to Postgres.

The connectors `RunIngestion` dependency lets the coordinator admit a bounded
`ingress.Drainer` over the hosted source replay handlers and Postgres writer.
With no participant supplied, the service admits no replay itself. Admission and
replay guard dependencies fence security-sensitive changes through local commit
and replay completion. Scheduling, source checkpoints and other service stages
have their own owners.

Distiller and assertion services execute database work only during private stage
admission. Distillation drains its feed pump before its queue. Assertion seeds
entities, drains hierarchy, gesture and command followers, sweeps missing work and
drains its queue. Both expose committed evidence and deferred work to the
coordinator and perform queue retention/reclamation in admitted housekeeping.
Waiting for the next assignment uses durable private state subscriptions without
Postgres listeners or polling. Explicit synchronous mutations keep their existing
transaction and serial-key contracts.
