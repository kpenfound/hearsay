# internal/control

The private boundary lets API, worker and source-sharded connector processes use
the sole connectors-owned inbox without Postgres. `Client` and `inbox.Store`
implement `inbox.Backend`; development all-mode shares the same backend in process.
`Host` owns the database and a separate listener. Its caller owns `Run` cancellation,
waits for it to finish, then calls `Close` to release the file lock.

## Authenticate private peers

Requests are POSTs to `/private/v1`. They require a bearer credential of at least
32 bytes and matching `X-Hearsay-Protocol`, `X-Hearsay-Deployment` and
`X-Hearsay-Config` headers. Version 1 refuses incompatible peers before dispatch.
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
`Check` also verifies admission at business IO and transaction commit boundaries.
There is no Postgres activity in the wait for an assignment.

Completion includes committed business evidence and, for deferred work, `RetryAt`.
The assignment version, completion and execution release commit atomically under
the current fence. An expired or failed execution cannot report success; a revoked
assignment cannot publish its completion. A response lost after commit is recovered
by reading the durable completion on restart. Uncertain execution acquisition or
an interrupted process can hold its lease until expiry, after which an admitted
recovery resumes idempotent business work. Recovery uses a new assignment ID for
deferred work and preserves the window and cutoff according to coordinator policy.
