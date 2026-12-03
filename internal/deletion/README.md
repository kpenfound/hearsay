# internal/deletion

Operator deletion: what a selector covers, the transaction that redacts it, the
fenced lifecycle that keeps reads refused until the cleanup is verified, and the
durable record of it. [docs/design.md](../../docs/design.md#the-delete-call) has
the product rules.

What belongs here: the forward walk (`Walk`), the redacting transaction
(`ApplyRequest`), the lifecycle around it (`ApplyFenced`, `Recover`, `Capture`,
`Complete`), the cleanup of local residue, and the read side of deletion records
(`List`, `Show`).

What does not:

- **Fences, epochs and reservations.** They are in
  [internal/authorization](../authorization/README.md).
- **Stage order.** `internal/window` admits the stages. The connectors owner runs
  `Recover` in `ingest`, and `service.SourceAccessAuthorization` runs `Capture` in
  `capture_authorization` and `Complete` in `reconcile_authorization`.
- **Rebuilding documents.** `internal/service/distiller` rebuilds each affected
  document and records it in the transaction that writes it.
- **Source tombstone rules.** They are in `internal/l0` and the connectors.

## The lifecycle

The API's `delete` ([internal/service/api/delete.go](../service/api/delete.go)) and
`hearsay delete --apply` ([cmd/hearsay/delete.go](../../cmd/hearsay/delete.go)) both
run `ApplyFenced`. The API also calls `Prepare` and `Begin` itself first, to stamp
its answer. `Apply` and `ApplyRequest` take no fence. Only `ApplyFenced` may call
`ApplyRequest` outside tests.

1. `Prepare` journals the request, so an interrupted deletion is recoverable.
2. `authorization.Authority.Begin` commits a deployment-wide deletion fence locally
   and waits for the response transmissions and mutations admitted before it.
   `Snapshot` and `Publish` refuse from that commit on, so every protected read
   answers 503 `current authorization is unavailable`.
3. `ApplyRequest` redacts L0, records the deletion and queues an expedited `distill`
   job for each affected document, in one transaction. The L1 rows stay as they are.
4. `Capture` records the exact fences whose mutation has been applied, before the
   window's derived work.
5. The distiller and the assertion worker rebuild. `l0.RecordRebuilt` commits with
   the document.
6. `Complete` checks in one repeatable-read snapshot that every document of the
   deletion has a rebuild record and no job left, that no stale stance, judgment or
   observation remains, and that no L1 document cites a deleted event. It then cleans
   local payloads and audits. It retires a fence only if it is the captured one,
   still current, under unchanged authorization state and the current assignment. A
   source deletion has no journaled request. Its resolved receipt takes the place of
   the rebuild records.

A failure, restart or lost response between `Begin` and retirement leaves the fence
pending and reads refused, and `Recover` applies a journaled request again. A Postgres commit, a finished stage, a published generation, an empty queue
or elapsed time does not retire a fence.

## How deleted content could be served, and what prevents it

An L1 document holds the deleted words until its rebuild commits. Reading that row
needs no new write, so an unfenced deletion exposes it for as long as the rebuild
takes.

| Link | Mechanism | Protection | Tests |
|---|---|---|---|
| Unfenced admission | L0 is redacted while the L1 row is unchanged. With no pending fence, an authorized reader gets that row. | `Begin` precedes `ApplyRequest` in both callers. `Calls.Call` takes `Snapshot` before any read and again after an authoritative one, and `Calls.Deliver` holds a `Publish` reservation through the write. | `TestConversationDeletionFencesUncommittedRebuild`, `TestAPIDeletionRetainsFenceAfterPostgresCommit`, `TestDeleteApplyNamesAConfiguredHumanOperator`, `TestSecurityChangeWaitsForTransmissionAndInvalidatesOldAuthority` |
| Rebuild scheduling delay | A debounced feed enqueue that moves an already due rebuild later lengthens the time the stale row exists. | `queue.Expedite` in the deleting transaction. A debounced `queue.Enqueue` changes a pending job only while its `run_after` is in the future by the clock at the time of the update, including after a lock wait. | `TestDeletionExpeditesAPendingRebuildDespiteAFurtherPumpRead`, `TestADebouncedEnqueueWaitingOnExpediteKeepsTheJobDue`, `TestADebouncedEnqueueKeepsADueJobDue` |
| Queued, blocked or failing rebuild | The row stays unchanged until the rebuild transaction commits. | The fence stays pending. `Complete` refuses without a rebuild record for each document. | `TestConversationDeletionFencesUncommittedRebuild`, `TestDeletionRebuildFailureKeepsDerivedReadsUnavailable`, `TestSeparateServicesNeverServeRemovedContent` |
| Retirement | Retiring a fence early, or the wrong one, reopens reads over a stale row. | Step 6, then `CompleteAdmitted` compares the whole fence, epoch included. | `TestConversationDeletionFencesUncommittedRebuild`, `TestDeletionRecoveryPreservesReceiptsAndLaterObligations`, `TestDeletionWaitsForLateSourcePayloadCleanup`, `TestDeletionCompletesAmongArrivals`, `TestSourceDeletionCompletesOnlyAfterDerivedReconciliation` |
| Late writes and replay | A worker prepared before the deletion, or queued work replayed after it, writes the words back. | The `deleted_document_provenance` trigger on `l1_docs`, the conversation source's per-artifact deletion rule, and residue cleanup before retirement. | `TestDeletedProvenanceRejectsDelayedDocumentWrites`, `TestConversationRepostsStayDeletedAfterCleanupAndOwnerRestart`, `TestDeletionCleansPendingConversationReposts`, `TestDeletionCleansPendingStaleEventsPreservingFutureRevisions`, `TestConversationMemoryEndToEnd` |

`TestConversationDeletionFencesUncommittedRebuild` is in
[cmd/hearsay](../../cmd/hearsay/conversation_deletion_e2e_integration_test.go). It
runs the real ingestion endpoint, coordinator and workers. Its four cases are all
services in one process, and separate services with the rebuild blocked after an API
deletion, blocked after a CLI deletion, and failing after a CLI deletion. Each
asserts the 503 from `get_l1`, `search` and `get_bundle` while the stored L1 row is
unchanged, first with the rebuild due and unadmitted, then with it blocked in its own
transaction or failing. It then asserts that the retired fence equals a captured one,
that the document is gone and that the unrelated document is still served. One
three-minute deadline, set before the deletion, covers all of it.

`TestConversationMemoryEndToEnd` is the whole conversation journey, in one process
and as separate services. One three-minute deadline covers its deletion from request
to clean reads, and it goes on to check replay, reposts and unrelated content.
`TestServicesProbeLocalStatusWithoutDatabaseOperations` and
`TestServiceReturnsNilWhenTheContextIsCancelled` assert the five-second shutdown.

## What this evidence establishes

**Observed.** One uninstrumented run of the conversation journey, selected together
with `TestRunUsageAndVersion`, `TestWindowStatusUsesPrivateProgressWithoutDatabase`
and `TestExplicitDatabaseDiagnostic`, failed because `get_l1` still returned a segment
quoting deleted messages after the three-minute rebuild wait. Isolated runs with diagnostics added passed.

**Demonstrated.**

- Absent admission is sufficient. A control run whose API handler called
  `ApplyRequest` with no fence served the deleted words with status 200 from all three
  reads. The L1 row was unchanged, the rebuild was due and no fence was pending.
- With the fence, the tests above get the exact 503 in each of those states.
- A control run without the due-job condition in the debounced enqueue failed
  `TestDeletionExpeditesAPendingRebuildDespiteAFurtherPumpRead` and
  `TestADebouncedEnqueueWaitingOnExpediteKeepsTheJobDue`.
- A delayed rebuild explains a stale row, not a successful read of it. Cases that seed
  a pending or failed rebuild show refusal, not how the observed read succeeded.

**Unknown.** The observed failure has no durable state from before its teardown. Its
scheduler, transaction and fence chronology is not established, and neither is whether
its fence was absent or retired early. The debounce race is not shown to have caused
its delay.

**Not covered.**

- The running-service test first reads after the delete call has returned. No test
  stops inside `ApplyFenced` to assert that `Begin` came first. That order is visible
  in the code.
- When a journey fails, `recordFailureState` logs the window, assignments,
  completions, jobs, pending fences and deletion provenance. It does not log
  `deletion.boundaries` or `authorization.completed`, which separate an absent fence
  from one retired early. They have to be read before teardown.
- The tests use a scratch Postgres and model stubs. They say nothing about a live Neon
  deployment.
