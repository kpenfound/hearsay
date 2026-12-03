# internal/l0

The event layer: what happened, as the source reported it.

**Belongs here:** the append-only store, ingest (idempotent on the event id,
which is derived from `source` + `native_id`), tombstones, the change feed, and
reading an event back by id for a provenance walk. `Replay` holds a
receipt ledger in the same Postgres transaction as an accepted mutation and its
job effects. Recovery returns that original safe outcome without reapplying a
committed mutation; local receipt completion happens only after commit. The
ledger stores receipt identity, an acceptance hash and the safe outcome, never
the accepted source text. Under stage admission, `Replay` uses `db.Begin` so its
receipt ledger, L0 event and job effects share durable commit admission and the
PostgreSQL transaction lock through the outer commit. Source-generated receipt
replay uses this same path. Artifact savepoints remain inside their enclosing
transaction. Explicit synchronous artifact/deletion operations retain their
separate transaction and security-scope rules.

`Store` implements `connector.Sink`, so a connector's `Emit` writes here. Three
things about it are worth knowing before you use it:

- **Nothing is ever updated, with one exception.** An edit arrives as a new
  event, because the revision token is part of the native id and so part of the
  derived event id. Re-emitting an unchanged event writes nothing; re-emitting
  an id with different content is a connector breaking the contract, and
  returns `ErrRewrite` rather than overwriting the row. The exception is an
  operator deletion, `Delete`, which redacts the covered rows' payloads in
  place in the caller's transaction, records the deletion in `l0_deletions`,
  and writes a `deletion` event under source `hearsay`.
  Every read hides a deleted row, `Get` says `ErrDeleted` (never
  `ErrRetracted`), and `Append` drops and counts a replay of one instead of
  calling it a rewrite. `RecordRebuilt` is how the distiller tells a deletion
  what became of each document it queued (`l0_deletion_rebuilds`).
- **A deletion at the source is a tombstone.** A tombstone event names the artifact it
  retracts. Revisions ingested before it are hidden — `Get` says
  `ErrRetracted`, `List` and `Changes` leave them out, and `Counts` shows
  the rows still there. A later revision restores the artifact; replaying an
  older tombstone cannot hide it. Tombstones stay on the feed, which is how a
  consumer learns to walk provenance forward. The one read past a tombstone is
  `Retracted`, which returns the hidden artifact's current revision so the
  distiller can tell which conversation it was part of; nothing serves what it
  returns.
- **The change feed never skips.** `Changes` hands out an event only once the
  transaction that wrote it has finished, and cursors move forward through
  finished transactions only, so a reader that stops and resumes misses nothing.
  The price is that the feed waits behind a write transaction that is still open
  rather than reading past it. It takes the same `Filter` a listing does — a
  cursor is a position in the whole feed, so the filter narrows what comes back
  and not where a reader is.

An artifact's history comes back oldest first by default, which is
[the connector contract](../../docs/connector-contract.md)'s ordering of
revisions **reversed**. `ListOptions.Newest` is the contract's own direction, and
that is the one to ask for when you want the *current* revision: an ACL re-sync
is a new revision, so the first result of the default order carries the access
list the re-sync replaced.

`Current` is the read everything above L0 actually wants: one row per artifact,
and the row is the revision that is current by the contract's order. A listing
hands back a history, which is what provenance needs and what distillation does
not — and doing the fold in one statement is also what keeps a limit meaningful,
because the limit counts artifacts there and revisions in a listing.

`Filter.Thread` reads every event that hangs off an artifact, such as a native
thread or tracker item. It matches the contract's own
rule — an event's `thread` is the root of the conversation, and its `parent` is
that root on a source with no threads — so it is one predicate either sort of
source answers, and it is indexed as the same expression. Channel windows use
`Filter.Container`, `Since` and `Before` with a separate index.

`Cursors` is where a consumer of the change feed keeps its position, one row per
consumer rather than per replica. It lives in the database because a consumer is
a stateless process that gets restarted: a distiller that lost its position would
re-distil everything ever ingested. A save never moves a cursor backwards, so two
replicas of one consumer cannot make the feed be read again; resetting one is
deleting its row.

`Resyncs` is the connector runtime's record of ACL re-syncs, one row per
container of a source: owed or not, the cursor of the walk, a generation that a
request bumps and a walk must still match to save or finish, and when the last
one finished. `Store.Exposed` is the read that goes with it, which containers of
a source have an artifact whose current revision is public; it reads a whole
source, so the runtime asks once at startup.

`BackfillCursors` is the other cursor, and it is not the same thing. A feed
cursor is a *reader's* position in the change feed and only moves forward; a
backfill cursor is a *connector's* position in one source's history, and it is
opaque — only the connector that produced one can compare two of them, so there
is no direction to enforce. It is here for the same reason the feed cursor is:
the process holding it is restarted, and history is the expensive half of
ingest. It implements `connector.CursorStore` the way `Store` implements
`connector.Sink`.

**Does not belong here:** anything that interprets an event. Distillation is
`internal/service/distiller` over `internal/l1`, and no code in this package calls a model. Connectors — the code
that produces events — live in `internal/connector`, and so does the event type
itself: the event shape is the connector contract, and this package stores it.

See [docs/design.md](../../docs/design.md#l0-events).
