# internal/connector

The contract a source connector implements, and the runtime that hosts them.

[docs/connector-contract.md](../../docs/connector-contract.md) is the
specification, and it is normative: a third party implements a connector from
that document without reading this package. The two change together or not at
all.

**Belongs here:** the L0 event type and everything in it — kinds, payload
metadata, identity hints, ACL entries, id derivation and validation — the
connector interface (lifecycle, push, poll and stream, backfill with a cursor, health),
the source config a connector consumes, the registry and the ingest gate, the
runtime that starts, supervises and shuts connectors down, and a fake connector
for tests. Individual connectors live in subpackages
(`internal/connector/github`, and so on). The `push` subpackage holds their
shared bearer authentication, JSON request handling, revision tokens and
retractions; source-specific validation and authorization stay in each connector. The
`ingress` subpackage binds these validators to the durable inbox, isolates
receipts by source and caller, and drains a captured ingestion cutoff through
transactional L0 replay. Every shipped HTTP ingestion source uses its queued handler in the service;
`Sink` remains the transaction-bound write interface during replay and explicit
synchronous operations.

**Does not belong here:** anything above L0. A connector emits events; it does
not distill, and it does not decide what an event means. Storing an event is
`internal/l0`; resolving an identity hint to a principal is
`internal/principal`.

The event type lives here rather than in `internal/l0` because the event shape
*is* the connector contract; `internal/l0` is what stores it. Hearsay's own
writers — `assert`, bundle audits and session handle audits — use the same
type.

The interface is the third-party extension point. Ingest modes are additive
optional interfaces; the base Connector methods remain required.

Six things to know about the runtime before changing it:

- **A connector's `Poll` has exactly one caller**, the loop or admitted source participant the runtime
  gives it, which is what lets a poller keep its position in memory without
  locking. Anything that would call `Poll` from somewhere else breaks the
  contract rather than the runtime.
- A `CursorPoller` uses that same caller and a separate runtime-owned durable
  cursor. Notifications can wake its poll loop; the cadence catches missed
  notifications.
- **The backfill cursor is stored before the next call is made**, so an
  interrupted backfill resumes rather than starting again. The store is a
  `CursorStore`, which is `LocalCursors` on the durable inbox boundary in a process and
  `MemoryCursors` in a test; with no store the runtime polls and does not
  backfill, because walking a source's whole history on every restart is worse
  than not walking it.
- **An ACL re-sync is the runtime's, not the connector's.** A `Resyncer` is
  walked one call at a time with the cursor stored in a `ResyncStore`
  (`LocalResyncs` on the inbox boundary), and what is owed is recorded there before a push
  handler answers; admitted source work also asks about every container L0
  still serves as public. A connector starts no goroutine of its own
  for one, because a walk held in a process is lost to a restart.
- **A chat command is the runtime's to record and apply, never the
  connector's.** A connector hands a parsed `Command` to its sink
  (`CommandSink`); the gate records its `command` event and calls the
  `CommandApplier` the process wired in (`internal/l2`'s `Commands`, which this
  package only names as an interface, so it imports nothing above L0), and
  returns the result for the connector to answer. A read-only source gets
  `ErrReadOnly` before anything is written.
- **Nothing reaches the sink except through a `Gate`.** The runtime builds one
  per source from the same config the allowlist is built from, so a container
  nobody configured is dropped and counted rather than written.

See [docs/design.md](../../docs/design.md#architecture-and-deployment) for how
`--source` selects which connectors a process hosts.

`AuthoritativeSource` confines Drive, Obsidian and Work collection/backfill to
`RunSources`. That same participant owns exposure discovery and all ACL-resync
work. The coordinator drains its captured inbox cutoff before admitting this
participant and requires its success before downstream stages. During a source
pass, `ingress.AdmittedFactory` accepts emissions locally and confirms their
shared receipt replay before a checkpoint or resync generation completes.
Background GitHub/Slack/Discord history and stream writes use the local gate;
the command recorder remains synchronous. Work peer gates are scoped to the
current replay transaction or admitted source pass, so propagation uses the
same authoritative operation across both sources.

Retained owner storage and private client connectivity are part of the deployment
contract. A source checkpoint and its accepted work must recover together; a blank
replacement inbox cannot establish acceptance or resync completion. Operators
must stop all participants before incompatible protocol replacement and preserve
pending receipts during drain/rollback. See [deployment and recovery](../../docs/deploy.md#storage-and-recovery).
