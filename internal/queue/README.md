# internal/queue

The job queue. One Postgres, no broker.

**Belongs here:** enqueue (transactional, deduplicating on `(kind, target_id)`
while a job is pending), per-target debounce and expedite, the two claim paths
and the hold, retries with backoff, the dead letter path, transactional notifications,
and finite worker drains.

**Does not belong here:** job handlers. What a `distill` or `assert` job does
belongs to the service that owns it. And no SQL against the queue tables from
outside this package — callers use the API, or the claim invariants stop being
enforceable.

The three things an implementer must not simplify away:
transactional enqueue, two claim paths (batch `FOR UPDATE SKIP LOCKED` for
unserialized kinds, `LIMIT 1` under an advisory lock for serialized ones), and
the dedupe on enqueue.

## Using it

A producer enqueues in the transaction that causes the job, so a job cannot
exist for a write that rolled back:

```go
kind := queue.Kind{Name: "distill"}
_, err := queue.Enqueue(ctx, tx, queue.Request{Kind: kind, TargetID: eventID})
```

Set `Request.Debounce` to `&queue.Debounce{Quiet: quiet, Max: maxDelay}`
to coalesce a target's enqueues over time. With no pending job, the queue
inserts one due at `now() + Quiet`. A duplicate whose pending job is still in
the future updates only `run_after`, to
`LEAST(GREATEST(run_after, now() + Quiet), enqueued_at + Max)`. The first
`enqueued_at` stays fixed. A running job permits a new pending job. Validation
refuses a non-positive quiet period, a maximum below it, or a request combining
`Debounce` with a non-zero `Delay`, before any SQL runs.

**A due job stays due.** Once a pending job is due, a debounced enqueue leaves
it untouched, including after an expedite or when its quiet period or maximum
has elapsed. The conflict update compares `run_after` against PostgreSQL's
`clock_timestamp()`: `now()` is the transaction start and could precede a
concurrent expedite; even the statement start could precede an expedite whose
row lock the enqueue waited for. Scheduling still uses `now()` in the formula
above. Non-debounced duplicates do nothing (`ON CONFLICT DO NOTHING`).

`Enqueued.Stored` is true for inserts and debounced updates, with the inserted
or existing job ID. It is true even when the formula leaves the timestamp
unchanged; a duplicate of a due job returns false with ID zero. Thus counts of
`Stored` include debounce updates, rather than counting distinct jobs.

`queue.Expedite(ctx, tx, kind, target)` makes an existing pending job due in
the caller's transaction. `client.Expedite(ctx, kind, target)` commits in its
own transaction, independently of a caller that may roll back. The explicit
kind may differ from the client's kind. Both return true when a pending job
exists (even if already due), notify that kind's channel on commit, and return
false without changing anything when none exists. Neither touches running
jobs. Enqueue notifications likewise commit with the write. Job completion, including
an external hold completed through `CompleteIn`, notifies the kind on commit too:
failure and lease reclamation announce released keys as well. A rolled-back
completion announces nothing. Workers open no dedicated listener: the coordinator
admits finite drains through the private control boundary.

A consumer drains one kind within an admitted stage:

```go
worker, err := queue.NewWorker(pool, queue.Config{Kind: kind, Concurrency: 8}, handle)
result, err := worker.Drain(ctx)
```

`Drain` processes batches with the configured concurrency and renews each active
job's lease. It waits for initial `run_after` and debounce deadlines within the
assignment deadline. Pending retries, terminal failures and externally held jobs
return incomplete evidence with the next due time so the coordinator can decide
when to admit recovery. An empty immediate claim alone does not establish completion.
`Maintain` performs reclamation and retention during admitted housekeeping.
Neither operation leaves a background timer, handler, heartbeat or listener running.

`DrainResult` distinguishes successful completions, retries and remaining work.
Its `Complete` method requires a confirmed queue status with no pending, running
or unresolved failed jobs. A later successful job for the same target resolves an
older failure for completion purposes. Retention keeps the latest such success
alongside the failed rows so housekeeping cannot erase the recovery evidence.

Handlers commit their business writes through `InJobTransaction`, which locks
and verifies the active job attempt's live lease and checks the assignment before
commit. Cancellation joins handlers and heartbeats without reporting unfinished
attempts through a detached context; later admission recovers expired leases.

`queue.Client` is what the worker is built on — `Claim`, `Complete`, `Fail`,
`Heartbeat`, `Reclaim`, `Purge`, `List` and `Stats` — and is also how an
operator reads a kind's depth or its failures.

Work a person is waiting on that must be serialized with a kind's jobs holds
the key instead of enqueuing, and ends the hold in the transaction that does
the work, which rolls back if the hold was lost:

```go
job, err := client.Hold(ctx, scope, target)
ok, err := client.CompleteIn(ctx, tx, job)
```

`Unfinished` tells a reader of what jobs write which targets still have work to land. Every `Config` field may be left
zero; the defaults are the ones the constants document.

## Things to know before changing it

- **A `Kind` is shared by both ends.** Whether a kind is serialized is a
  property of the kind, not of a row: the table cannot tell, so the service
  that enqueues the work and the worker that runs it must use the same `Kind`
  value. `Request.Validate` refuses a serialized kind with no serial key, and
  an unserialized one with a key, which is what stops the common mistake.
- **`serial_key` is `''` and never null.** The serialization check is
  `r.serial_key = j.serial_key`, and under null that comparison is unknown —
  a key-less job on a serialized kind would pass it against every running job
  and escape serialization on the one path that exists to enforce it.
- **A batch claim under the advisory lock still breaks the invariant.**
  `LIMIT 1` on the serialized path is correctness, not throughput.
- **The serialized claim names READ COMMITTED and requires it.** Its advisory
  lock works because each statement takes its own snapshot, so the `UPDATE`
  sees what the previous holder of the lock committed. Above that level the
  snapshot is the transaction's and is taken by the statement that *waits* for
  the lock, so a claim would decide a serial key was free using a snapshot from
  before the job on it started. Nothing else pins the level — `db.Open` passes
  the URL to pgx as it is — so `claimSerialized` asks for it by name.
- **An enqueue must never abort the caller's transaction, which is why
  `Request.Validate` is fussy about bytes.** A NUL or invalid UTF-8 in an id,
  or a NUL in the trace carrier, is a statement error inside the caller's
  transaction (22021, 22P05) rather than an error returned to the caller. Any
  new field written to a row belongs in that validation.
- **A running job does not occupy the pending-target index**, so a target can
  have a job running and another pending. Anything that moves a job back to
  pending — `Fail`'s retry, `Reclaim` — has to decide first whether the target
  is already pending, and supersede the job (`done`, `last_error` saying so)
  rather than collide; `Reclaim` is one statement over the kind, and a single
  collision would abort it for every job. A collision the statement's snapshot
  could not see is a 23505 it runs again for.
- **A hold is the third way a job starts running**. It takes the
  claim lock, reads the jobs running on its key and inserts its own row
  already running, so no claim takes the key after it; then it waits for
  those jobs, and not for any whose lease has expired. Inserting only when the
  key is free would starve behind a backlog. The kind's worker must treat a
  reclaimed hold's target as done.
- **The invariant is tested, not asserted.** The serialized claim's test runs
  concurrent workers over jobs sharing a key and fails if two are ever running
  at once. Keep it that way — it is the reason the queue is code we own rather
  than a library.

Admitted handlers, feed/cursor transactions, claims, holds, completion/failure,
heartbeats, reclaim/purge and pool-backed enqueues/expedites use the shared
`db.Begin`/`db.InTransaction` commit boundary. Pool-backed enqueues include the
assertion sweeps for documents, decisions, assertions and owed replies. Enqueues
on an existing transaction stay atomic with their caller. Handler writes retain
the job-attempt row lock and lease check inside the shared deployment lock;
transactional notifications retain their commit semantics. Synchronous callers
without stage admission retain their ordinary database path.
