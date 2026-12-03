# Measuring when Hearsay uses Postgres

Hearsay processes accepted work in one window every quarter hour and leaves
Postgres alone in between. This runbook shows how to see that on a deployment, how
to measure whether a Neon compute suspends as a result, and what each kind of
evidence does and does not show. How freshness, storage and deployment work is in
[Deploying Hearsay](deploy.md#freshness-status-and-intentional-database-wakes).

There are three kinds of evidence, and one does not stand in for another:

| Evidence | What it shows | What it does not show |
|---|---|---|
| Hearsay's own counters and the local tests below | Every operation and socket Hearsay's processes used | Other clients of the database; whether anything suspended |
| Postgres's view (`pg_stat_activity`) | Every connected client | Anything about Neon; reading it is itself a connection |
| Neon's endpoint state, operations and consumption | Suspension, resumption and compute time | Which client caused a resumption |

**No live Neon deployment has been measured.** Nothing in this repository
establishes a suspension, a bill reduction or a savings percentage. The
[Neon section](#measure-a-neon-deployment) is the procedure for observing the first
two on yours.

## What wakes Postgres

Each database operation carries one of these reasons in the probe counters.

| Reason | When |
|---|---|
| `startup` | A service starts and validates the schema; `hearsay migrate` and `hearsay reconfigure` connect too |
| `ingestion`, `distillation`, `assertion`, `authorization_reconciliation`, `housekeeping`, `projection` | An admitted window, at :00, :15, :30 and :45 UTC, until it completes. A window with nothing to do still runs its stages |
| `ownership_commit_recovery` | An owner restarts while an earlier commit's outcome is unknown |
| `demand` | A cold read (a first request, an evicted or invalidated one, another caller's), a synchronous mutation such as `decide`, `assert` or `delete`, a chat command, an operator command |
| `watch_cache_miss` | A watch whose cursor is outside retained history, such as after an API restart |
| `diagnostic` | `hearsay diagnose database` |

A window starts four times an hour whatever happens. A compute whose autosuspend
timeout is *T* can sleep at most for the 15 minutes less the window's run, the
30-second idle expiry with its one-second cleanup scan, and *T*. With Neon's
five-minute default and a window that ends in one minute that is under nine minutes
in each quarter hour; a timeout of 15 minutes or more leaves nothing. Every cold
read in between starts *T* again.

These never open a connection: accepting an event, looking a receipt up, `/healthz`
and `/readyz`, `hearsay window-status`, a warm `get_bundle`, `get_l0`, `get_l1` or
`stance_history` with its audit and session, and a watch waiting inside retained
history.

### Reads between windows

Protected reads and watches are refused with 503, and wake nothing, while a
security obligation is pending: a deletion, an owed re-sync, or an event that may
change who can read something. They are served again when a window has verified it.
Ordinary events change no access and do not cause this;
[the authorization contract](../internal/authorization/README.md#accept-events-that-change-no-access)
lists what each source can prove and what still refuses reads, which includes every
message or reaction removal and the first use of an access list in a container.
`hearsay window-status` reports `security.fences` by kind and
`security.proven_domains`, the number of source groups whose routine events need no
fence. A source's domain is proven by the first window that completes after it has
settled. That window also settles the ordinary events that arrived before the proof
and wait for the next one. Events are accepted throughout: a pending deletion refuses
reads and replay, never ingestion. An event that does change access, or makes no
claim, refuses reads until the window that replays it, so a source with one in every
quarter hour leaves little time in which reads are served.

## Read the counters

The counters need no database. Take them from all four processes: one quiet API
proves nothing about the others.

```sh
snapshot() {
  docker compose exec -T api hearsay window-status | jq -c '{state, failure, stage: .window.stage, cutoff: .window.cutoff, stage_duration, overrun, retry_at, generation: .last_successful.generation, generation_age, pending: .backlog.pending, retryable: .backlog.retryable, oldest_pending_age, security}'
  for s in api:8080 connectors:8081 distiller:8082 assert-worker:8083; do
    docker compose exec -T "${s%%:*}" wget -q -O - "http://127.0.0.1:${s##*:}/readyz" |
      jq -c --arg service "${s%%:*}" '.database | {service: $service, live_connections, opened_connections, socket_writes, socket_bytes, reasons}'
  done
}
```

On Kubernetes use `kubectl exec deploy/hearsay-<service> --` in place of
`docker compose exec -T <service>`.

| Field | Read it as |
|---|---|
| `pending`, `oldest_pending_age` | Accepted and not yet in Postgres. Older than a window and a half means windows are not completing |
| `retryable`, `failure`, `retry_at` | A stage or record deferred; the owner's log names it |
| `stage`, `stage_duration`, `overrun` | The active stage, how long it has run, and time past its boundary (nanoseconds) |
| `generation`, `generation_age` | The last completed window and how old it is. Only a completed window publishes |
| `live_connections` | 0 between windows, about 31 seconds after the last use |
| `socket_writes`, `socket_bytes`, each `reasons` count | Unchanged across a quiet interval. They are cumulative since the process started |

`GET /v1/read-status` and `/v1/watch-status`, with a caller's headers, report cache
entries, bytes, limits, `hits` and `misses`. A rising miss count between windows is
the usual cause of an unexpected `demand` wake: callers asking for things that were
not asked for before, or more distinct requests than the cache holds.

To check one interval, take a snapshot a minute after a window has completed, and
another a minute before the next boundary, with the callers, watches and probes you
normally have:

```sh
snapshot > before.json; sleep 600; snapshot > after.json; diff before.json after.json
```

Quiet means that for every process `opened_connections`, `socket_writes`,
`socket_bytes` and all `reasons` are identical and `live_connections` is 0 in both.
`pending` may grow. If a process restarted in between, its counters restarted too:
start again.

## Measure a Neon deployment

You need the Neon API key of a project member and the project and endpoint ids. Run
this from a machine that does not use the database.

```sh
neon() { curl -fsS -H "Authorization: Bearer $NEON_API_KEY" "https://console.neon.tech/api/v2/projects/$NEON_PROJECT/$1"; }
```

1. **Read the actual timeout.** Record it with the plan; do not assume the default.

   ```sh
   neon "endpoints/$NEON_ENDPOINT" | jq '.endpoint | {current_state, suspend_timeout_seconds, autoscaling_limit_min_cu, autoscaling_limit_max_cu, last_active}'
   ```

   `0` means the plan's default (five minutes when this was written), `-1` means the
   compute never suspends, anything else is seconds. If it is `-1` or at least 900,
   Hearsay's schedule cannot let it suspend.
2. **Find the other clients.** Anything else that connects keeps the compute awake:
   monitoring, a pooler's health check, dashboards, a BI tool, `psql`, logical
   replication, another Hearsay. Stop them for the measurement or subtract them. List
   them once, during a window, when the compute is awake anyway:

   ```sql
   SELECT usename, application_name, client_addr, state, backend_start FROM pg_stat_activity WHERE datname = current_database();
   ```

   Do not poll this. A query between windows is a wake, and so is opening the Neon
   SQL editor or the Tables view.
3. **Prepare.** Let at least two windows complete, with `security.fences` empty and
   `pending` falling to the arrivals since the cutoff. Warm the reads your agents
   repeat. Record the image digest, configuration digest and the timeout.
4. **Record for at least four windows (one hour).** On the host:

   ```sh
   while sleep 20; do date -u +%FT%TZ; snapshot; done > hearsay.log
   ```

   Elsewhere, at the same time. The Neon API reads the control plane and does not
   start the compute:

   ```sh
   while sleep 20; do date -u +%FT%TZ; neon "endpoints/$NEON_ENDPOINT" | jq -c '.endpoint | {current_state, last_active}'; done > neon.log
   ```
5. **Take Neon's own record of the interval.** `operations` lists when the compute
   started and suspended; the project's totals give compute time.

   ```sh
   neon "operations?limit=100" | jq -r --arg e "$NEON_ENDPOINT" '.operations[] | select(.endpoint_id == $e and (.action == "start_compute" or .action == "suspend_compute")) | [.created_at, .updated_at, .action, .status] | @tsv' | sort
   curl -fsS -H "Authorization: Bearer $NEON_API_KEY" "https://console.neon.tech/api/v2/projects/$NEON_PROJECT" | jq '.project | {active_time_seconds, compute_time_seconds, consumption_period_start}'
   ```

   Read the totals before and after the hour. They can lag, so wait for them to stop
   moving. If a field or action name differs, Neon's API reference decides.
6. **Correlate.** For each `start_compute`, find what Hearsay did in that minute:

   | Near the start | Cause |
   |---|---|
   | :00, :15, :30 or :45, and stage counters moved | The window |
   | `startup` moved | A restart, migration or reconfigure |
   | `demand` or `watch_cache_miss` moved | A cold read, mutation, command or catch-up; `misses` moves with the first |
   | No counter moved in any process | Not Hearsay: another client, or Neon itself |

   For each `suspend_compute`, the compute should follow the last operation in any
   process by the idle expiry plus the timeout. Much later means something else held
   it; never, with Hearsay's counters still, means the same.
7. **Report** the timeout, the hour's start and suspend times, the awake time (the sum
   of each start to its suspension, or the change in `active_time_seconds`), the number
   of starts by cause, what else was connected, and the read latency after a start
   separately from a warm one. Compare with an hour of the previous release under the
   same load before saying anything about a difference. Billing also counts storage,
   transfer and a minimum size, so quote only figures from the invoice or the
   consumption API, for the period they cover.

## Local evidence

Both procedures run in Dagger against a local Postgres, with a stub model and stub
sources, and reach no provider.

### A quiet interval across the four services

```sh
dagger check --go --go-package=cmd/hearsay --go-test=TestSeparateServicesLeavePostgresIdle
```

It runs connectors, distiller, assertion worker and API as separate processes, each
behind a proxy that counts the Postgres connections and bytes it carries, with one
retained inbox and the real private HTTP boundary. After a window and the cleanup it
measures for a minute (`HEARSAY_E2E_QUIET` changes it) while, every second, each push
source posts ordinary events (conversation messages, tickets created, edited and
commented, sessions started, next actions, project edits and updates, signed
repository deliveries), agents read four calls in a session with audits, three
watches wait and every probe is polled. It fails on any operation, connection or
byte in any process, any refused read, or any connection Postgres still reports.

One run on 2026-12-03 on a Dagger Cloud engine, built with the race detector:

| In 60 seconds | Count |
|---|---|
| Events accepted, from nine senders | 540 |
| `get_bundle`, `get_l0`, `get_l1` and `stance_history`, each warm, in a session and audited | 120 each |
| Watch waits that ended without a notification, over three watches | 6 |
| `/healthz` and `/readyz` probes | 240 |
| Postgres operations, connections opened, bytes written, in any process | 0 |
| Most connections held at once; backends Postgres reported at the end | 0; 0 |

Every process had closed its connections 31 seconds after the reads that warmed the
cache began, with the load running. The inbox gained a record for each event and an
audit for each read, to within the 16 the test allows for what was in flight at either
end. The next window, stepped forward by the test's clock, replayed what preceded its
cutoff and notified the three watches. It raised the counters of all four processes,
so the zeros are not those of counters that stopped counting.

`TestSeparateServicesRestrictAccessAmongRoutineEvents`,
`TestSeparateServicesNeverServeRemovedContent`,
`TestSeparateServicesRecoverFromCrashes` and
`TestReconfigureMovesSeparateServices` in the same package hold the restrictions,
removals, crashes and configuration changes to the same processes.

### Before and after

```sh
dagger api call hearsay compare \
  --baseline "https://github.com/kpenfound/hearsay#398690790c709acb6406576c10f7a26a27c37415" -o ./compare
```

This builds the commit before windowed processing and the working tree, runs each as
four processes over the same inputs and writes `before.json` and `after.json`. The
working tree keeps its production quarter-hour schedule. Expect half an hour.

One run on 2026-12-03 on a Dagger Cloud engine, baseline 3986907, with the default
one-minute phases. All requests succeeded. Executions and connections are totals over
the four processes as their Postgres proxies saw them; the probes and watches
run through every phase. Latency is at the caller, 50th / 95th percentile.

| Phase | Executions before | after | Most connections before | after | Latency before (ms) | after (ms) |
|---|---|---|---|---|---|---|
| Idle, 1 min: probes and three watches | 779 | 0 | 13 | 0 | – | – |
| Ingesting, 1 min: one event a second | 2689 | 0 | 14 | 0 | 1.8 / 3.2 | 0.9 / 1.3 |
| First cold read after idling | 3 | 3 | 14 | 1 | 4.1 / 4.1 | 12.9 / 12.9 |
| 50 cold reads in sequence | 150 | 150 | 14 | 1 | 0.5 / 1.3 | 2.5 / 3.5 |
| 200 warm reads in sequence | 600 | 0 | 14 | 1 | 0.6 / 1.0 | 1.7 / 2.4 |
| 320 warm reads, 32 at once | 963 | 0 | 14 | 1 | 7.8 / 10.6 | 7.7 / 21.5 |
| 320 cold reads, 32 at once | 960 | 960 | 14 | 4 | 5.8 / 9.0 | 13.1 / 25.5 |
| Warm reads, 1 min: one a second | 1516 | 0 | 14 | 1 | 1.5 / 2.2 | 2.5 / 3.6 |

Accepting an event, idling and warm reads execute nothing. A cold read executes the
same three statements as before, takes about 2 ms longer, and opens a connection when
none is held, as on the first read after idling. The single connection beside the
sequential and burst warm rows is the cold phase's, not yet expired. In the last row a
priming read opened it, and it closes inside the minute at the cost of its five-byte
termination message. No window ran during the working tree's phases.

Reads are slower here than the baseline's: a sequential warm one by about 1 ms, and
a burst's 95th percentile by two to three times, because each response first commits
its audit to the inbox's disk and reserves its publication with the owner. Local
Postgres answers in a fraction of a millisecond, so this shows the cost of that
boundary and not what a database in another network answers in. What improves here
is access to the database and the latency of accepting an event, not that of a read.

## Limits of these measurements

- The stub model answers at once, so a window's length and a burst's latency say
  nothing about a real provider's.
- Local Postgres does not suspend. The cold read after a Neon resumption also pays the
  compute's start, which only the Neon procedure sees.
- Counters start with each process. A crash loop is visible as `startup` operations.
- The proxies and counters see Hearsay's processes. They cannot see another client.
- The documents the local corpus holds are few. Cold reads on a large one are slower
  in both versions.
