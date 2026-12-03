# internal/inbox

The connectors process owns one bbolt database on retained local storage. Other
processes use `internal/control`; they never open or share the database file.
Postgres remains authoritative for L0 and derived knowledge. This package holds
accepted work, replay outcomes, source checkpoints and coordination state only.

## Accept work and checkpoints

`Append` and `Accept` return receipts only after a bbolt write transaction commits
with file synchronization enabled. bbolt is pure Go and works in the shipped
Linux images without a database daemon or cgo. Copy-on-write pages and synced
metadata provide crash recovery. The storage device must honor fsync and retain
its data across replacement containers. Opening the database also syncs its
parent directory so initial creation survives a crash.

An acceptance identity is `(owner, kind, identity)`. Identical payload bytes with
the same identity return the original receipt and sequence. Different bytes
refuse with `ErrConflict`. Producers must preserve their identity and exact
serialized payload on an uncertain transport result. They must not generate a
new identity to retry. Global sequences increase only with new accepted records;
refused transactions do not consume sequences.

`Accept` commits up to 128 appends and 128 compare-and-swap state changes together.
Use it to advance a source cursor with its accepted page. A checkpoint must never
advance before its work is durable. Resync consumers compare the version they
read when completing an obligation, so completion cannot clear a newer request.
A lost response to a mixed batch can produce a version conflict on retry: inspect
the durable checkpoint and retry appends by their original identities. No partial
batch result is returned after a refusal.

`CaptureCutoff` persists the current sequence for a window identity and returns
that same cutoff on retries and restart. `PendingThrough` pages unresolved records
in sequence order using an exclusive `after` sequence, an inclusive cutoff and
a count limit of 1 through 128. Pages also have an 8 MiB encoded byte target.
Pending and retryable records remain unresolved. Only a confirmed committed or
valid terminal outcome resolves replay; the business replay writer decides which
outcome is valid and records it after its authoritative transaction commits.
Resolved outcomes are immutable except for identical retries. Outcome codes are
at most 128 bytes and references at most 2048 bytes, covering the full encoded
L0 event identity. The encoded outcome must fit its 4096-byte reserved space;
refused outcomes leave the record unresolved.

## Retain or refuse

Opening storage requires an existing absolute directory with owner read/write/search permission and without group or world
write permission, a regular mode-0600 database file and a matching deployment,
configuration digest and schema. Structural and application integrity are checked
before serving. bbolt's exclusive file lock refuses a second writer, including a
writer in another process. Use a local filesystem with reliable exclusive locks;
network filesystems and concurrent mounts in other owners are unsupported.

`MaxPending` limits unresolved records. `MaxPayload` bounds each payload and state
value. `MaxBytes` bounds logical retained storage, including keys, identity
hashes, checkpoints, cutoffs, fence acquisitions and a per-record outcome reserve.
It is not an exact filesystem quota: bbolt has page overhead and keeps its file's
high-water size while reusing freed pages. Provision additional physical space.
Pending records are never evicted to make room. Capacity exhaustion returns
`ErrCapacity`; no receipt or checkpoint advance is returned.

`Prune` removes resolved payloads and outcomes only after `OutcomeRetention` from
their last outcome update. Pending and retryable records have no expiry. Receipt
lookup returns `ErrNotFound` identically for expired, unknown and foreign receipts.
This result provides no evidence of success or failure; callers must not infer
that work committed. Minimal identity hashes remain charged to capacity for the
lifetime of the store. An identical expired acceptance retry returns `ErrExpired`
instead of accepting it again. At eventual identity capacity exhaustion, expand
the configured budget or deliberately retire the deployment after draining it.

Disk-full, failed sync/write and corrupt or inaccessible state return
`ErrStorage`. After a write failure the open store refuses further operations;
stop the owner, inspect storage and restart with the same retained directory.
A failed write may have committed without an acknowledgement, so retry the same
identity. Never delete or recreate the file as an automatic recovery action.
Close waits for active transactions and wakes local state waiters. Context
cancellation refuses a transaction before commit when observed; cancellation or
response loss during a durable commit can leave its result uncertain, which the
stable identity resolves.

Back up the directory with the owner stopped and retain the deployment identity
and configuration used to open it. Restore it while all other owners are stopped.
A retained-storage restart preserves acknowledged work; loss of the volume does
not. Deletion and authorization own cleanup admission. `Compact` checks the supplied
state versions and ownership in the same local transaction that discards resolved
payloads through a cutoff. It preserves original acceptance hashes, ownership,
receipts and safe outcomes, so identical retries return their original receipts
and changed bytes still conflict. Pending unrelated work remains intact.
A terminal `deleted` replay outcome also discards its payload immediately.
Redacted records survive integrity checks and reopen with no payload bytes.
These are logical deletion guarantees; retained-volume and backup access remains
subject to the deployment's storage policy.

Commit reservations and an incomplete ownership-handoff gate persist in synced
metadata and count against `MaxBytes`. They carry no knowledge payloads.
`AcquireFence` and assignment version changes atomically close admission before
examining unresolved reservations. Required authoritative exclusion runs outside
the local transaction; no store mutex blocks a participant's validation or
release while recovery waits. Uncertain transactions have no time-based expiry.
A missing authoritative barrier refuses replacement with `ErrRecovery` while
preserving the gate, fence and reservations across reopen. The
[private commit protocol](../control/README.md#exclude-authoritative-commits-during-handoff)
defines transaction eligibility, idempotent retries and recovery.
