# internal/window

This package owns admission, ordering and durable progress for the common
15-minute processing schedule. Business replay belongs to connector ingress;
source collection belongs to the connector runtime; queue and transformation
semantics belong to their workers. Postgres remains authoritative for knowledge.

The exclusive inbox owner hosts one coordinator. It waits for UTC quarter-hour
boundaries, records a window identity, and captures a durable fixed cutoff under
that identity. Restart resumes the recorded window before admitting another.
An overdue window keeps its cutoff and stage; completion schedules the next
future boundary rather than starting overlapping catch-up windows.

Stages run consecutively without another cadence delay:

1. Ingestion drains through the captured cutoff. Both a verified successful
   drainer result and locally resolved captured ingestion are required.
2. Registered source participants perform admitted authoritative collection,
   exposure discovery and resync. Emissions use synchronous receipt replay;
   unrelated arrivals above the cutoff remain queued.
3. The registered authorization participant durably captures exact settled source
   obligations, then the distiller drains its feed and jobs.
4. Assertion worker drains its followers and jobs, then the authorization
   participant verifies current derived ACL provenance before retiring captured
   source fences. Failure retains denial and blocks the window.
5. Both workers complete housekeeping, followed by local inbox retention.
6. Registered projections prepare bounded disposable data. One local transaction
   publishes the completed generation and marks the window complete.

Every admission and completion has a stable assignment identity, window, cutoff,
generation and ownership fence. Admission and coordinator progress commit
together. A committed completion survives a coordinator restart. Duplicate
messages cannot regress progress. Ownership replacement closes durable commit admission and, when reservations
exist, drains eligible PostgreSQL commits under an exclusive transaction lock
before the replacement fence becomes effective. The reservation-free path is
entirely local. Participants hold a shared transaction lock through their actual
business COMMIT/ROLLBACK, revalidate admission under that lock and cancel/join
active work on admission loss. See [the handoff contract](../control/README.md#exclude-authoritative-commits-during-handoff). An interrupted execution without a durable completion
retains its lease deadline before replacement. Production assignments have a
one-hour deadline, independent of the 15-minute cadence. This bounds abandoned
execution recovery and permits overruns without overlapping windows.

Deferred, failed and expired stages remain explicitly blocked. The next retry is
admitted at a common boundary or a later worker-supplied retry/lease deadline.
Successful participants in that stage retain their completion. No background
Postgres retry, listener or leader-election query runs during these waits.
Startup schema validation and explicit synchronous mutations retain their
separate admission rules.

Projection consumers use control.Register or control.RunProjection and stage data
under Assignment.Generation. They keep the completed generation readable while
preparing and switch only on the matching control.PublishGeneration in
window_generations/current. A failed preparation leaves the previous marker
current. The publication transaction checks the participant registry, so a
concurrently registered preparation cannot be omitted. A consumer that loses
disposable preparation on restart must fail closed or use its authorized
authoritative read path. A content generation establishes freshness, never
permission.

ReadStatus and hearsay window-status read only the private local boundary. They
expose the active cutoff, stage, task progress, failure code, scheduled retry,
stage duration, overrun, backlog, oldest pending age and the last successful
generation with completion time and age. Durations in JSON are nanoseconds.
A persisted handoff reports `ownership_commit_recovery` and outstanding commit
reservations until authoritative exclusion succeeds. These reads report known
progress rather than continuous database reachability.
