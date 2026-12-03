# internal/db

Postgres: the pool, the migrations, and the plumbing the layer packages share.

**Belongs here:** pool construction and configuration (pgx v5 natively, not
`database/sql`), transaction helpers, the startup schema-version check, and the
migrations in [`migrations/`](migrations).

`Open` gives a reachable pool for database administration and explicit
diagnostics. `Connect` verifies that the database is at least as new as the
migrations in this binary, and is what service commands use. `Migrator` is goose,
and it is the only thing here that opens a
`database/sql` handle — goose is a `database/sql` library, and that import lives
in one file so that nothing else reaches for it.

**Does not belong here:** table-specific queries. The L0 store's SQL lives in
`internal/l0`, L1's in `internal/l1`, and so on; this package holds what all of
them need.

**Migrations:** plain SQL, `NNNNN_short_description.sql`, `-- +goose Up` and
`-- +goose Down` in every file, embedded with `go:embed`. Applied by
`hearsay migrate up` as a deploy job before the new services roll — never
automatically at production service startup. Development-only `hearsay all`
migrates its own database before starting the services. A service whose binary is newer than the database
refuses to start.

Tests never build a schema of their own: they run the same migrations, so a
missing one fails CI instead of being papered over by a fixture. `dbtest` opens
the migrated database that `HEARSAY_DATABASE_URL` names, or a scratch database
of its own, for the integration tests of every layer.

Pools retain zero minimum connections and zero minimum idle connections, even
when connection parameters request a minimum. The initial idle expiry is 30
seconds; `pool_max_conn_idle_time` explicitly overrides it. Local cleanup scans
run at most one second apart, or at the shorter configured expiry. Expect normal
idle closure by expiry plus one scan and scheduler/close latency, not at an exact
instant. The integration check verifies that the default burst backend disappears
within 35 seconds and that later cleanup scans neither open sockets nor write.

The pinned pgx v5.11 health ticker only inspects local idle/lifetime metadata and
creates minimum connections. With both minimums zero it never creates a quiet
connection. Acquisition pings and TCP keepalives are disabled; a demanded query
on a broken reused socket reports its error through the normal operation path.
Acquired connections and transactions must still be promptly released by callers.
A dedicated connection must have an active-work owner that cancels its wait and
closes it before returning idle; pool expiry cannot close a dedicated socket.

`PoolConfig` attaches `Activity` to pgx and the dialed sockets. Copies of a pool's
connection configuration share accounting, including dedicated connections.
`WithWake` labels startup, ingestion, distillation, assertion, housekeeping,
projection, authorization reconciliation, demand, diagnostic and ownership commit recovery work.
Unlabeled/unknown reasons count as demand, so unclassified work is visible.
Snapshot deltas expose connection attempts,
acquisitions, statements, batches, copies, prepares and raw socket writes/bytes,
including pgconn operations that bypass the query tracer. Close protocol writes
are included; begin a quiet measurement after every connection has closed.
Counters contain no SQL, arguments, credentials, source text or error bodies.
Replacing the tracer or dial function bypasses this accounting and is reserved
for controlled test instrumentation.

`hearsay diagnose database --timeout 10s` intentionally opens Postgres and checks
its schema. Failure returns a command error; success prints safe accounting JSON.
It performs no migrations. Run it deliberately rather than wiring it into a
routine probe.

`Begin` and `InTransaction` fence admitted authoritative writes through the actual
outer transaction boundary. A durable private reservation precedes the
deployment-scoped shared PostgreSQL transaction lock; admission is validated
after locking and before COMMIT. A known finished transaction releases its
reservation. An ambiguous COMMIT keeps it for exclusive handoff recovery.
`CommitBarrier` holds the matching exclusive lock through the durable owner
transition, using a connection only for required recovery. Direct synchronous
contexts retain ordinary transaction behavior. See the
[control contract](../control/README.md#exclude-authoritative-commits-during-handoff)
for lock order, private response loss and retained-storage recovery.
