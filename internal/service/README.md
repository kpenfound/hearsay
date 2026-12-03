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
call layer, served twice; the two health endpoints are each service's own.

- `/healthz` is 200 while the HTTP process is alive, including while it is
  initializing or unable to perform its role.
- `/readyz` reads local state only. It is 503 while initialization or the first
  private-control observation is pending, when durable storage/control is
  unavailable or at configured capacity, after an observed database/stage
  failure, or when a worker lacks its required model capability. Failed judgments
  make workers unready until a successful judgment. Source status remains part
  of connector readiness. Errors are fixed sentences without source content,
  credentials or database error text.

Every Run validates the schema once at startup. Routine probes perform no
Postgres operations and do not claim continuous database reachability. Real
processing and demand operations update the last-known database status. Admitted
stages report complete, incomplete and failed outcomes independently through
`Readiness.ObserveStage`, which also labels their database work. A successful
job, database operation or housekeeping stage cannot erase another stage's
failure; that stage must complete successfully. `Readiness.StageResult` accepts
additional role failures; coordinating callers may supply `Deps.Readiness`.

A cancellable, joined monitor observes the authenticated private boundary once
per second with a two-second deadline. It reports storage availability, pending
records, retryable records, oldest acceptance and retained logical bytes without
Postgres. A lost private owner causes unready status; a successful observation
restores control health. Services without an injected/configured control boundary
have no control monitor. Deployed commands always configure that boundary.

Probe bodies include content-free database activity counters when the pool has
Hearsay accounting. Counters cover acquisitions, connection attempts, statements,
batches, copies and prepares by wake reason, plus actual open/closed sockets and
socket writes/bytes across pooled and dedicated connections. Reads of these
counters perform no IO. Treat them as cumulative per-process observations; take
before/after snapshots after pool cleanup to measure a quiet interval.

The API keeps bounded serving and preparation banks, each limited to 128 hot
requests and 8 MiB of retained requests, results and audit templates. Bundle
and handle hits precede reach, container ACL and session lookup. Each result
requires its original caller/session and trusted configuration/security stamp,
plus the current completed generation. Misses use the ordinary authorized
readers. Projection assignments refresh only retained requests and publish
their prepared bank after the matching completed-generation marker.
Responses carry completion time, age and whether they came from a completed
window or a demand read. `ReadProjectionStatus` reports local counts, bytes,
hits, misses and publication state without IO.
Authenticated `GET /v1/read-status` serves that process's accounting.
If a read refresh or invalidation loop fails, the API discards retained reads,
reports unready and keeps its probe endpoints available. It retries registration
and generation lookup through local control once per second until recovery or
cancellation. Recovery does not clear another processing stage's failure.

Every bundle response and session handle call appends its own audit through an
atomic local security-stamp guard before delivery. Required audit failure
withholds the response. The connectors owner replays audits through the shared
receipt transaction during housekeeping and defers arrivals above the fixed
cutoff. ID-only payloads, closed ACLs and occurrence-time attribution remain
the session/evaluation contract.
Successful synchronous decisions and Discord commands advance a shared local
read-content revision. All API processes discard values prepared under an older
revision without marking a content generation complete. Security epochs remain
independent and continue to gate every read.

A preparation that begins under a pending ingestion, re-sync or deletion fence
withholds: it completes with code `withheld`, prepares no reads or watch histories
and lets the window finish, because the fence can retire only in a later window.
Reads stay refused until it does and then start cold. The watch boundary still
advances over distilled events, so cursors stay continuous. A fence that begins
during a preparation makes it incomplete, and a pending policy fence always does.

The API also registers required `api-watches` projection work. Its independent
serving and preparation banks each hold at most 128 authorized scope/filter
requests, 8 MiB and 512 notifications per request. At most 128 calls wait locally.
Requests expire after 30 minutes without use; window refresh preserves that limit.
Private completed-generation and authorization subscriptions wake the waits.
Warm cursor ranges bypass reach and session reads and perform no Postgres IO.
Restart, eviction and expired history use authoritative catch-up through the
saved completed feed boundary, labeled `watch_cache_miss`. No timer scans the
database. Deletion removes retained arguments and buffered notifications under
their admission redaction epoch. Response publication holds the shared security
permit through transmission. Authenticated `GET /v1/watch-status` exposes local
retention, waiters and counters without IO.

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
The durable owner supplies this participant by default through `internal/window`.
It uses the common 15-minute schedule; private clients run registered source
participants and wait for admission. Direct dependency-injected callers with an
empty control mode supply their own admission when needed. Admission and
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

The durable connectors owner registers and runs `SourceAuthorization` beside
ingestion. The coordinator admits its source-token capture before distillation
and its authoritative ACL verification after assertion. Both are finite stages
over the same private boundary. Verification failures report blocked processing;
source fences remain effective across retries and restart. Ownership and
assignment guards protect completion without advancing assignment versions.

Supported layouts run one process per role, with connectors as the only retained
volume owner. Clients use private port 8084 and never mount the embedded store.
Root filesystems are read-only; owner directory permissions and retention are
provisioned separately. Replacement stops all old participants before new protocol
peers start. See [deployment operation](../../docs/deploy.md) for drain, rollback,
private credentials and retained-volume recovery.
