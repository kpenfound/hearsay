# internal/control

The private boundary lets API, worker and source-sharded connector processes use
the sole connectors-owned inbox without Postgres. `Client` and `inbox.Store`
implement `inbox.Backend`; development all-mode shares the same backend in process.
`Host` owns the database and a separate listener. Its caller owns `Run` cancellation,
waits for it to finish, then calls `Close` to release the file lock.

## Authenticate private peers

Requests are POSTs to `/private/v1`. They require a bearer credential of at least
32 bytes and matching `X-Hearsay-Protocol`, `X-Hearsay-Deployment` and
`X-Hearsay-Config` headers. Version 3 refuses incompatible peers before dispatch.
Each request is bounded to at most 16 MiB; individual inbox payload/state limits
also apply. Requests and state waits have a 30-second server deadline. An idle
client may reconnect and wait after its last observed version; all messages are
durable, so a missed notification cannot erase state. No Postgres listener or poll
is involved. Request cancellation and owner shutdown cancel outstanding waits.

The runtime host accepts a trusted service credential supplied by environment
reference. This credential can read pending payloads, write outcomes and update
coordination state. Keep it separate from public principal and source credentials.
Source authentication and body/allowlist validation belong to the ingress adapter,
which supplies the authenticated receipt owner. `NewHandler` also supports
restricted producer credentials: these can append and look up only their owner's
receipts, and cannot change checkpoints, inspect other work or coordinate stages.
Unknown, expired and foreign receipt lookups have the same not-found result.

The listener must stay on loopback or an isolated service network. Plain HTTP
requires a trusted private network or an encrypted service tunnel; use HTTPS to
an authenticated TLS proxy when crossing networks. The client refuses redirects
and embedded URL credentials. Never mount the handler on public API or webhook
routes, log credentials or payloads, or expose the private port through public
routing. Deployment packaging owns network policy and credential delivery.

## Persist coordination

`Read`, `Wait`, `Change` and `Put` encode typed state with compare-and-swap
versions. `Put` recognizes an identical retry at exactly the next version, so a
lost response does not multiply a stage completion or invalidation acknowledgement.
For multi-value transactions use `Accept` and inspect durable versions after an
uncertain result. Namespace and key selection belong to each consuming service.
`Checkpoint` and `Resync` are shared cursor/obligation shapes. `Window`,
`Assignment`, `Completion`, `Invalidation`, `InvalidationAck`, `PrepareGeneration`,
`PreparedGeneration` and `PublishGeneration` define transport shapes for their
business owners. Storage does not interpret stage evidence, authorize a content
read, open ingestion barriers or publish projections on their behalf.

A coordinator acquires a durable monotonic fence with a unique acquisition
identity, preserves that identity on retries and supplies the nonzero token on
every coordinated state/outcome transaction. A later acquisition supersedes the
old token, and the old acquisition identity cannot regain ownership by retrying.
The storage owner checks the token in the committing transaction. A worker must
also use the coordinating service's fence at its business write boundary; local
state fencing alone cannot fence a Postgres mutation. Window ordering and leader
recovery are the coordinator's responsibility.

Service-only `Compact` applies deletion's local cleanup with transactional state
and ownership guards. Restricted producer credentials cannot compact or inspect
other owners' records. Compaction retains receipt outcomes and identity hashes;
resolved payload bytes may be absent from a lookup.

`Stats` exposes sequence, pending depth, oldest pending timestamp, retryable count,
logical bytes and current fence. Storage and capacity failures return typed errors;
the HTTP protocol sends fixed safe error codes without underlying storage details.
A transport error after acceptance is uncertain: retry the original identity,
never a newly generated one. See [the inbox contract](../inbox/README.md) for
retention, crash guarantees and backup/recovery.

## Execute admitted work

`RunParticipant` waits on durable `stage_assignments` keyed by participant name.
Assignments require a unique ID, window ID, matching participant, supported stage,
current nonzero fence and finite future `ExpiresAt`. The worker services are
`distiller` and `assert-worker`; they accept their own processing stage and
`housekeeping`. The coordinator owns order, cutoff barriers and recovery timing.

A participant takes an exclusive durable execution lease before running its
handler. Replicas wait for its release or expiry. Handlers inherit the assignment
deadline and join all owned work before returning. While work is active, checks
against the private boundary cancel it on revocation, fence change or lost contact.
`Check` verifies admission at business IO. Authoritative commits use the durable
reservation and lock protocol below.
There is no Postgres activity in the wait for an assignment.

Completion includes committed business evidence and, for deferred work, `RetryAt`.
The assignment version, completion and execution release commit atomically under
the current fence. An expired or failed execution cannot report success; a revoked
assignment cannot publish its completion. A response lost after commit is recovered
by reading the durable completion on restart. Uncertain execution acquisition or
an interrupted process can hold its lease until expiry, after which an admitted
recovery resumes idempotent business work. Recovery uses a new assignment ID for
deferred work and preserves the window and cutoff according to coordinator policy.

## Prepare and publish projections

`Register` durably adds a required named stage participant, with at most 64
registrations. A registration survives disconnects and restarts; absence does
not establish success. Sources and ordinary stages are captured at window
admission. Projection registrations are checked again before publication.
`RunProjection` registers a participant and runs bounded `projection` assignments.
A participant can also register explicitly and use `RunParticipant` when its
process serves several stages. Names share the assignment namespace and must
identify the same process role across stages.

`Assignment.Generation` identifies the disposable generation being prepared.
Preparation must retain the previous completed data and report success only
when all its bounded work succeeds. Consumers observe or wait on
`Generations/Current` for a `PublishGeneration` marker before exposing prepared
data. Marker and completed coordinator progress commit together under the current
fence. A registry compare-and-swap protects concurrent registration. Lost local
preparation requires a safe miss or refusal, never exposure of partial data.
Authorization and deletion guards remain separate requirements for every read
and preparation.

A participant whose completion is fenced or revoked keeps waiting for recovery
admission. Its old business work is already joined. Its durable execution lease
still excludes replacement execution until expiry if release could not commit.

## Exclude authoritative commits during handoff

`ReserveCommit`, `ValidateCommit` and `ReleaseCommit` are authenticated service
operations shared by private clients and the in-process owner. A reservation
records a stable transaction ID, deployment, fence, assignment ID/version and
handoff epoch before any transaction can become eligible to commit. Retry an
uncertain reserve with the same request; an identical retry returns the same
permit. Validation is read-only and repeatable. Release is idempotent and marks
a known finished transaction; a finished permit cannot be used again.

`db.Begin` and `db.InTransaction` own the outer PostgreSQL transaction. They take
the deployment's shared transaction advisory lock before business locks, then
validate the durable permit under that lock. They revalidate immediately before
COMMIT and retain the lock through the actual outer COMMIT/ROLLBACK. Savepoints
run inside that boundary. A COMMIT error or unconfirmed rollback retains the
reservation. Failure or loss of a private response never establishes rollback.
Cancellation and execution-lease expiry cannot erase outstanding reservations.

All `AcquireFence` calls and every version change in `stage_assignments`,
including completion's assignment guard, use the same owner-side handoff. The
owner serializes handoffs and atomically checks outstanding reservations while
closing admission. With no outstanding reservations and no incomplete handoff,
the change stays entirely local. Otherwise it durably records a closed gate,
releases the local store transaction, and obtains the matching exclusive
PostgreSQL transaction lock. Only while holding that exclusion can it atomically
apply the ownership/assignment change, advance the handoff epoch, retire old
reservations and reopen admission. An already eligible transaction may finish
before replacement becomes effective. A transaction delayed before its shared
lock fails validation after the epoch or assignment changes.

The lock order is owner handoff serialization, short local gate transaction,
PostgreSQL exclusive lock, short local transition transaction. Participants take
a short local reservation transaction, PostgreSQL shared lock, then short local
validation/release transactions. Neither path holds a local store transaction
or mutex while waiting on PostgreSQL or private transport. Participants do not
need the handoff serialization lock to validate, roll back or release.

The closed gate and reservation ledger survive retained-storage reopen. An
interrupted handoff leaves its proposed mutation unapplied; the next acquisition
or assignment retry rechecks the current durable versions and resumes exclusion
before committing a replacement. Even if a late release resolves the last
reservation, an incomplete gate requires the exclusive barrier. PostgreSQL or
private-control unavailability and storage failures refuse progress. `Stats`
reports `handoff` and outstanding `reservations`; window status reports
`ownership_commit_recovery` while the gate is closed. Recovery logs the wake
reason `ownership_commit_recovery`, releases its transaction afterward, and has
no periodic database cleanup or leader-election loop.

The connectors runtime installs `db.CommitBarrier` on its local store before
serving or starting the coordinator. A store without a barrier refuses a handoff
that needs authoritative recovery with `ErrRecovery`. Known finished identities
remain charged to the local storage budget until the next ownership/assignment
transition; unresolved identities never expire. Ownership fencing is independent
of authorization/deletion scope fencing and does not replace those guards.

All service binaries in a deployment use protocol version 3. Drain and stop old
participants before changing the owner or protocol version, then start matching
clients. An incompatible client is refused before dispatch; a rolling mixture of
commit protocols is unsupported.
## Fence security changes

The authorization authority uses durable epochs, scope fences and response
reservations over this private boundary. Every protected response contacts the
owner before transmission and retains exclusion through its write and flush.
An invalidation subscription is an eviction signal; it cannot grant access.
Version checks with `inbox.Change.CheckOnly` participate atomically without
advancing another protocol's state version. The security contract and completion
requirements are in [the authorization package](../authorization/README.md).

All serving, source and worker processes must use the same protocol and
configuration. Stop and drain serving participants during a rollout; mixed
protocol peers are refused. Retained security catch-up precedes serving after
initialization. Never bypass a pending fence with an authoritative database read.

The coordinator admits `capture_authorization` after sources and before distillation,
and `reconcile_authorization` after assertion. The connectors owner registers the
required authorization participant before starting the coordinator. These use
the same durable assignments, authenticated transport, execution cancellation,
and authoritative commit reservations as other stages. Reconciliation verifies
current source provenance; a completion marker alone never proves ACL safety.
