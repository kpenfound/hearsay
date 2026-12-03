# Hearsay design doc

An open-source context platform for teams using coding agents. Hearsay ingests team communication and artifacts, distills them into layered knowledge with provenance, and serves scoped, permission-filtered context bundles to agents and humans through a small read/assert API.

Status: implemented end to end: nine source types, four services, MCP/HTTP
reads and assertions, human corrections, evaluation, Compose and Helm, with
Jev's typed judgments deciding outcomes, topics and stances. Ownership views
and a shipped embedding provider remain open. First consumer: `shed`. Generalized for any team.

## Problem

Decisions about a piece of work are made across Slack threads, meetings, issue comments, and PR reviews. When a human hands work to a coding agent, they either give it one of those sources or manually distill all of them into a long prompt. Hooking an agent up to Slack or Discord removes some friction but centralizes nothing. The session moves from a terminal to a chat thread and the context stays scattered.

Hearsay is the thing the agent asks instead. Chat apps, CLIs, and trackers become interfaces to it, not the place context lives.

## Non-goals

- Not an orchestrator. Hearsay does not assign, schedule, dispatch, or deliver work. Orchestrators (shed, others) consume Hearsay.
- No work-unit model. Issues, epics, and change units are entities that documents reference. Their shape and lifecycle belong to the tracker and the orchestrator.
- No message delivery. Directives are events like any other. Consumers subscribe to changes; nothing is pushed with delivery guarantees.
- No code mirror. Agents have the repository. Hearsay holds the vocabulary, ownership, constraints, and change history around code, not the code.
- No query-time synthesis. Hearsay does not answer questions with an LLM. It returns structured context; the consumer reasons.

## Layer model

|Layer|Holds|Answers|Mutability|
|---|---|---|---|
|L0|Raw events from every source|What happened|Append-only, tombstones for deletion|
|L1|Distilled documents, one or more per L0 artifact, flat rows in one schema|What was said|Rebuilt from L0|
|L2|Entities, topics, stances, and the edges between them|What it means|Incremental, human-correctable|
|L3|Derived views: current decisions, scope state, ownership|What is true right now|Rebuilt from L2 at any time, never written directly|

L0 and L1 are flat. L2 is the graph. Generative model work happens at write
time (L0 to L1, L1 to L2). Reads are structured lookups; with an `embed` tier,
search makes one model call to turn its query into a vector, never to synthesize
an answer. The shipped provider catalogue has no embedding adapter, so search
currently runs on full text alone.

## L0: events

Every source connector writes L0 only. An event is `{id, source, native_id, kind, time, payload (JSONB), acl}`. Sources include Slack threads and messages, GitHub issues, PRs, reviews and commits, meeting transcripts from Drive, wiki pages, tracker tickets, factory and agent work updates (projects, workstreams and their updates), agent session events (start, end, tool calls, assertions), and a person's conversation with their agent. Source gestures are also L0 events; CLI gestures go directly through the shared L2 gesture ledger with a generated event id as the idempotency key. The narrow source-reply exception belongs to runtime components, not connectors.

A person's conversation with their agent (Kern) is the `conversation` source, a push connector: an agent the source allows posts one message per `POST /hooks/<source id>` with its own API bearer token, and the source's settings name exactly one owner, a configured human, and those agents. Each message is one event and its own artifact (`<conversation>/<exchange>:<role>`), so the owner's words (authored by the owner) and the agent's answer (authored by the agent) of an exchange never share text, and the conversation id is the event's `thread`. Every event's access list names the owner alone: no other person, and no agent acting for another person, reads a message or anything derived from it, whether a document, a stance, a position, an edge, a bundle or a stance history, even on a topic that also holds evidence they may read; the posting agent reads it only as an agent acting for the owner. A valid post durably queues locally and answers `202` with a caller-scoped receipt, without a Postgres operation. Authenticated receipt lookup is local too. At replay, a message with the content the artifact's current revision holds writes nothing and records the same event id; changed text (voice rewriting a rendering) is a new revision that becomes current, never a conflict; the owner's words may be posted alone, marked interrupted, and the mark is kept on the event and shown in the document that quotes it. A post from an agent the source does not allow, one naming another owner, an unknown field or a malformed body is refused with a 4xx status and writes nothing, and replay of a message the owner has deleted writes nothing and resolves its receipt as `terminal` `deleted` ([The `delete` call](#the-delete-call)). The messages are distilled per conversation, as a transcript is ([L1](#l1-distilled-documents)), and which of them a distillation has covered is what [`coverage`](#the-coverage-call) answers. The request and the stored event are in [the connector contract](connector-contract.md#conversation-kern), the settings in [configuration](config.md#conversation-source).

Durable ingestion uses one captured inbox cutoff per admitted batch. The shared
`ingress.Drainer` replays ingestion records in sequence order through that cutoff
and leaves later arrivals untouched. It stops on unknown or transient failures;
only confirmed Postgres commits and deterministic refusals allowed by existing
rules resolve records. Downstream admission requires a verified complete result
and no drain error, including after restart. The Postgres receipt ledger commits
with L0 and transactional job effects, so a crash after Postgres commit but
before local completion recovers the original outcome without repeating its
mutation. The local receipt never claims completion before that confirmation.
Every shipped source accepts asynchronous work on this boundary. Source and
backfill cursors and ACL-resync obligations live beside the inbox, including the
separate Drive live cursor. Upstream-only history and stream collection may run
between windows; stream acknowledgements and checkpoint advancement follow
local durable acceptance. Tracker and Work defer authoritative inheritance and
record/deletion lookup to receipt replay. Drive, Obsidian and Work collection,
exposure discovery and database-dependent resync run only through the explicitly
admitted source participant. That participant's emissions are durably accepted
and synchronously replayed through the shared writer before its checkpoint or
resync generation completes. A failed participant blocks downstream admission.
Later incoming records remain queued for their captured window. Resync completion
compares the requested generation, retaining concurrent requests across restart.
Chat commands keep their synchronous recorder/applier and intentional database
wake; their event is not also queued.

Admission and replay guard hooks fence security-sensitive mutations through the
local acceptance and replay commits. Receipt identities and outcomes retain no
source text in the Postgres ledger; the durable local inbox owns unresolved
payloads and configured resolved-outcome retention.

Agent activity is a first-class source. An agent's tool calls and proposals enter L0 so that later assertions can trace back to what the agent retrieved and chose.

The exact shape a connector emits — the id format, the `kind` vocabulary, the metadata `payload` must carry, how idempotency, edits and deletions work, and the interface a connector implements — is [the connector contract](connector-contract.md).

## L1: distilled documents

A common envelope plus a per-kind body. Every L1 doc is one row in one table.

```yaml
id: l1:discord:thread:123456789012345678
kind: chat_thread | chat_burst | meeting_segment | conversation_segment | pr | issue | commit | wiki_section | decision | agent_turn
artifact_class: merged_pr | spec | meeting | issue | pull_request | commit | chat_thread | dm | agent
state: { core: proposed | started | blocked | completed | abandoned, native: ... } # optional, stated by source
source: { system, native_id, url }
l0_refs: [event ids]                  # provenance, required
time: { created, updated, last_activity }
participants: [{ principal_id, role: author | reviewer | attendee | agent }]
scope: [entity ids]                   # tracker items, code entities, projects
references:                           # typed, extracted deterministically
  - { type: pr, id: dagger/dagger#1234 }
  - { type: system, id: engine }
  - { type: person, id: kyle }
  - { type: l1, id: l1:meeting:... }
acl: [...]                            # inherited from source at ingest, re-synced on change
text: ...                             # embedded
raw_text: ...                         # full-text indexed (with body.summary and outcome), never embedded
embedding: ...

body:
  summary: ...
  question: ...                       # chat, issue
  outcome: ...                        # what was concluded, if anything
  outcome_kind: resolved | decided | proposed | open | none
  open_questions: [...]
```

Design points:

- `references` come from link parsing, @-mention resolution, known system names, and the paths a change touches matched against code entities' path patterns (most specific entity first), not from the LLM. The paths stay in L0; a document keeps the entities, not the files. They are the join key for L2 topic matching and cost nothing to recompute.
- `outcome_kind` is the L2 trigger. Only docs marked `decided`, `proposed`, or `resolved` enter the assertion pipeline.
- Meetings are segmented per topic. One meeting produces several `meeting_segment` L1 docs, each with one `outcome`. The segmentation call selects numbered transcript line ranges; repeated ranges for one topic combine into one document. Stable topic labels anchor IDs across edits. Each segment carries its transcript event provenance, inherited ACL and attendee roles, while typed references are extracted from that topic’s source lines without model output. Removed topics are retracted when the transcript changes or disappears.
- A person's conversation with their agent (a `conversation` source) is segmented the same way. Its current messages share a `thread`, are ordered by when they were said, and are numbered as speaker-labelled lines (`Owner`, `Owner (interrupted)`, `Kern`). One segmentation call returns topic ranges; each topic becomes one `conversation_segment` L1 doc, and a topic that resumes later joins its earlier document. Each segment's `l0_refs` are exactly the message events whose lines it quotes, so a greeting no topic takes is cited by none. Its class is `dm`, and its ACL is the owner's alone, folded from its events. Only the owner's own words can become the owner's stance: the outcome sentence is kept only where it cites Owner lines, Jev judges the outcome over the owner's lines with the agent's as context, and the assertion worker reads a stance's position from that sentence alone, so something only Kern decided asserts nothing. One transaction reconciles the conversation's segments and records which message revisions the distillation read; that record is what says a message was processed, because job state and documents cannot.
- A markdown document is partitioned at headings, including nested headings. The material before the first heading (or the whole page without headings) is an intro section. Each section is independently distilled as `wiki_section`; unchanged sections may retain provenance to an earlier L0 revision that contains the same text. A changed source ACL refreshes every current section.
- Chat conversations also emit bursts (single-author runs that pass rarity and length gates) so tangent facts survive summarization.
- A secrets and PII scrub runs before `text` is written.
- The distiller is stateless and idempotent. Any L1 doc can be regenerated from its `l0_refs`. Distillation is debounced per document across all sources: `HEARSAY_DISTILL_QUIET` (default `30s`, `0` disables) waits for a quiet period, capped by `HEARSAY_DISTILL_MAX_DELAY` (default `5m`) from the first enqueue. A due job stays due; an admitted worker waits for its due time within the stage deadline.

## L2: the graph

The graph is readable through `traverse`, a bounded sequence of typed steps over `entity`, `topic`, `stance`, L1 `document` and `principal` nodes. Its edges and inverses are `part_of` / `has_part` (entity → entity), `topics` / `about` (entity → topic), `documents` / `scope` (entity → document), `stances` / `topic` (topic → stance), `evidence` / `cited_by` (stance → document), and `supersedes` / `superseded_by` (stance → stance). The edges without inverses are `anchors` (entity → document), `owners` (entity → principal), `author` (stance → principal) and `participants` (document → principal). Principals are terminal: they cannot be starts and have no outgoing edges. L0 is excluded.

### Entities

Anything documents are about. Entities form a hierarchy through `part_of` edges, and a document can reference entities at any level.

```yaml
entity:
  id: code:dagger/dagger:engine/server
  type: module | service | symbol | tracker_item | project | person | team
  aliases: [engine, the engine, engine server]
  path_patterns: [engine/server/**]     # code entities only; resolved against HEAD at read time
  part_of: [code:dagger/dagger:engine]
  owners: [principal ids]
```

Code is an entity namespace, not a document corpus. What the agent cannot get from the repo is the map from how humans talk ("the engine") to where the code is, who owns it, and what constraints apply. Path patterns rather than file lists survive refactors.

Tracker items (issues, epics, change units) are entities of type `tracker_item`. Hearsay knows their id, what references them and, where the source states it, one of five core states (`proposed`, `started`, `blocked`, `completed`, `abandoned`). It does not know their state machine.

Work sources declare `work:<source>:<project>` entities of type `project` and
`work:<source>:<project>#<workstream>` entities of type `tracker_item` at
runtime, named by their current artifact titles with origin `source`. Projects
sit under their declared repositories; workstreams sit under their project.
Deleting an artifact removes its entity and incoming edges, leaving children.

`part_of` edges come from four sources, ranked: `code/` configuration over tracker hierarchy over work updates over repository structure, where a code entity is part of the nearest entity whose path patterns contain its own. For each entity the highest-ranked source that sets any parent replaces the others' parents, and an edge that would close a cycle is dropped from the lower-ranked source. People restructure the hierarchy by editing `code/`, and nothing inferred overrides it.

Aliases are learned by co-occurrence (a PR touching `engine/server/` linked from a thread that says "the engine" is one vote) and confirmed or rejected by humans. CODEOWNERS and repo structure seed the initial map.

### Topics and stances

A topic is a question the team has taken positions on. A stance is one position, from one source, at one time.

```yaml
topic:
  id: topic:...
  name: "migration strategy for engine schema v3"
  about: [code:...:engine/server, tracker:gh:dagger/dagger#1234]

stance:
  topic: topic:...
  position: "hand-run migrations for this release"
  author: principal id
  time: ...
  evidence: [l1 ids]
  supersedes: stance id | null
  judgement: changes | restates | null
  tier: ratified | inferred | contested
```

The history of stances on a topic is the record. "Current decision" is a derived view (L3), not a stored fact. When a Slack thread decides one thing and a meeting later reverses it, both stances exist, the newer links to the older, and the meeting segment carries the reason.

The assertion worker records `judgement` against the current position shown for an existing topic: `changes` or `restates`, including a paraphrase. A stance opening a topic, one added to a topic whose current position was withheld from the worker because its evidence is less readable than the document, and older stances without a recorded judgement have `null`. Reads do not infer this from position text.

Tiers:

- Ratified. A human confirmed it, or it landed in an authoritative artifact (merged PR, frozen spec, CODEOWNERS). Agents act on it.
- Inferred. The assertion pipeline's best reading. Agents cite it and proceed.
- Contested. Recent stances disagree. Agents ask before acting.

Source authority is configured per scope ([config.md](config.md#authority)). A merged PR outranks a meeting, which outranks a Slack thread, which outranks a DM, unless a scope says otherwise.

### Anchors

Durable artifacts that define a scope, as distinct from recent activity. A design issue, an RFC, an ADR. Anchors are pinned explicitly, inferred as the most-referenced L1 doc within a scope, or defaulted by kind. Capped at four per scope; more than that is a signal the scope is too broad.

### L2 write path

Serialized per scope to avoid topic-merge races. For each new L1 doc with a qualifying `outcome_kind`, extract its positions, find the candidate topics it may continue by reference overlap first, then the words the document's distillation shares with a topic's evidence, then embedding similarity where an `embed` tier is configured (full text is what a deployment without one relies on), let Jev's same-question judgments pick the topic each position continues ([Jev judgments](#jev-judgments)), then append a stance or open a topic. Topic merges and splits are cheap human actions. Wrong merges are the expected failure mode and must be one gesture to undo. Gesture jobs and topic-operation holds use the same scope's serialized `assert` key.

## Jev judgments

Hearsay's pipeline decisions are Jev's (TypeSafe's System One) answers to
atomic yes/no questions, combined in code: Jev makes judgments and code makes
decisions. The generative tiers write all prose, positions and topic names, and
classify or match nothing themselves.

- **Outcome.** Four questions over a document's text: was work finished or a
  question answered, did the team adopt a binding choice, is something put
  forward that nobody has agreed to, is the matter still being worked out. The
  first confident yes, in that order, makes the outcome resolved, decided,
  proposed or open; with none it is none. A chat burst asks nothing: its
  containing thread owns the conclusion.
- **Topic.** For each extracted position, one question per candidate topic:
  does it answer the same question? The most probable confident yes is the
  topic it continues; with none it opens a new topic. One document never puts
  two positions on one topic.
- **Stance.** Against a matched topic's readable current position: does the new
  position give the same answer? A confident yes restates it; anything else
  changes it. A position the document's readers may not read is never shown,
  and the stance's judgement is then unknown.

Only a confident yes counts, at the configured `llm.judgments.threshold`. Jev
is required by the distiller and the assertion worker, which refuse to start
without its model and key. A Jev call that fails, after its retries, fails the
job, and the queue retries it as it would a failed model call; there is no
second decision path. Each answer is journaled atomically with the output it
decided, against the effective input identities it read, so a rerun over the
same inputs reuses it and an upgrade never reinterprets a past judgment. ACLs
and operator deletion cover the journal. Workers report Jev's health through
the `judgments` object in `/readyz`. A failed last judgment makes the worker
unready until a successful judgment. Readiness reads only local initialization,
private storage/control and last-known processing status; it never queries
Postgres. Startup validates the schema, explicit `hearsay diagnose database`
checks remain available, and deployed migrations run separately.

Bundle assembly, search, standing, authorization, command and gesture
application and deletion make no judgment calls. Confidence is not validated
correctness: negation, ambiguity, proposal versus decision, domain language and
adversarial source text are risks to measure on a team's own data
([jev-evaluation.md](jev-evaluation.md)). Pipeline reports include model calls,
Jev requests and retries, with unknown usage and cost kept unknown.

## L3: derived views

Rebuilt from L1/L2 on demand. Never written directly. The views are current
stances, recent activity, open questions and anchors.

- Current stances for an entity, including stances inherited from ancestor entities, tagged as inherited.
- Recent L1 activity on a scope.
- Open questions on a scope.
- Ownership and "who knows X" from participation and authorship.

## The context bundle

The primary read. Built deterministically from L2 and L3 for a given scope and principal. Pointers plus one line of distillation per pointer. The optional event-backed directive is the triggering L0 message verbatim; other sections carry no raw source text. Every line carries an L1 or L0 id the consumer can follow.

```yaml
bundle:
  directive:                   # optional; the triggering event, verbatim
    text: "@agent skip the migration, we'll do it by hand"
    from: kyle
    via: slack:#eng-infra:thread-8891
    l0: evt:...

  scope:
    entities:
      - { id: tracker:gh:dagger/dagger#1234, line: "..." }
      - { id: code:engine/server, owners: [kyle], aliases_matched: ["the engine"] }

  anchors:                     # cap 4
    - { l1: l1:issue:1200, kind: design_issue, line: "engine schema v3 design", pinned_by: kyle }

  stances:                     # active only; inherited ones marked
    - topic: "migration strategy for engine schema v3"
      current: "hand-run migrations for this release"
      tier: inferred
      since: 2026-09-05
      supersedes: "automate via job"
      evidence: [l1:meeting:..., l1:slack:...]
    - topic: "Decision retry-cap"          # a decision of a work source's log
      current: "Cap retries at 5 with jittered backoff."
      tier: ratified                       # the source it was posted to decides
      evidence: [l1:projects-owner:p1#policy:decision:retry-cap]
      decision: { id: retry-cap, decider: owner, status: current, l1: l1:projects-owner:p1#policy:decision:retry-cap }
      # a superseded one: { status: superseded, superseded_by: retry-cap-2, superseded_by_l1: l1:... }

  recent:                      # cap 5 by count, never by time
    last_activity: 23d
    items:
      - { l1: l1:pr:1250, kind: pr, when: 23d, line: "adds schema v3 table, merged" }

  open_questions:
    - { line: "who runs the migration in staging?", evidence: [l1:...] }

  conflicts:                   # computed, not retrieved
    - { topic_id: topic:migration-strategy, current: "hand-run migrations for this release", tier: inferred, stakes: "not yet ratified" }

  handles: { get_l1, get_l0, search, stance_history, resolve, traverse }
```

Rules:

- Budget of roughly 1 to 2k tokens. Drop from the bottom. `recent` shrinks before `stances`. Ratified stances never drop.
- `recent` is capped by count. A scope idle for three weeks needs its last five touches more, not less. Age is surfaced as `last_activity`, never used as a filter. When trimming, dedupe by kind before cutting by recency so five CI comments do not crowd out the one meeting that changed the plan.
- `anchors` are not subject to the `recent` cap. The design doc is what the activity is about, not activity.
- A decision a `work` source recorded is a stance with a `decision` entry: its id and decider, whether it is `current` or `superseded` and by which decision, and the L1 document holding its full record. It is served once, on the entity it belongs to — a workstream's bundle also serves the decisions it inherits from its project — and, like any stance, is held to the budget. `traverse` carries the same entry on the topic and stance nodes.
- No code content. Entity ids and path patterns only.
- Identical output regardless of which interface asked. That is the test of centralization.
- Cacheable. The API retains at most 128 hot read requests and 8 MiB of
  requests, encoded results and audit templates per serving bank. A separate
  preparation bank has the same bounds. Requests include the operation and
  whitespace-normalized arguments, human, agent and session. Argument field
  order and duplicate fields are preserved for both identity and refresh so
  they retain the operation decoder's semantics. An authoritative read proves
  reach, inherited/container ACLs and session access under the loaded
  configuration and trusted security epoch. Only that same caller and epoch
  can reuse the result. Authentication runs on every HTTP and MCP request.
  Hits consult the private local authority and completed-generation marker;
  they perform no Postgres reach, ACL, session, watermark or audit operations.
  Bundle, L0, L1, stance history, search, resolve and traversal share these
  limits. Eviction, lost preparation and restart cause authorized misses.
- The coordinator admits refresh of retained requests during projection.
  Preparation uses the ordinary readers without producing response audits.
  It keeps the serving bank separate and publishes the whole prepared bank
  only after the matching completed window, generation and ownership fence
  appear on the private boundary. Failed preparation exposes none of its
  results. A preparation that begins while a security obligation waits for
  a later window prepares nothing, so that window can run. Expected missing or refused targets leave the hot set. A miss can
  observe newer committed content without completing a generation.
  Responses include `freshness.generation`, `completed_at`, `age_seconds` and
  `origin`: `completed_window` for prepared results or `authoritative_read`
  for demand reads. Generation zero means no completed window is known.
  Age measures time since completion, not a guaranteed freshness bound.
  Authenticated `GET /v1/read-status` reports retained entry/byte bounds,
  preparation size, hits, misses and the process's known publication state.
- Security stamps remain independent of content generations. A pending or
  untrusted authorization/deletion transition refuses hits and fallback reads.
  The API discards invalidated results and drops retained requests on observed
  deletion or policy invalidation. Retained arguments keep their admission's
  redaction epoch through refresh. Preparation, publication and invalidation
  purge older requests from both banks, including when deletion completed
  before its notification arrived. Delayed notifications preserve requests
  admitted after that deletion. Refresh and retention use security mutation
  reservations; actual response delivery holds a publication reservation.
  A completed content generation cannot authorize a superseded result.
  Synchronous decisions and Discord commands advance a shared local content
  revision so another API process cannot reuse the result that preceded them.
  This invalidates disposable values without completing a window or altering
  authorization grants.

## Read and assert API

Exposed over MCP and HTTP. Deliberately small.

|Call|Purpose|
|---|---|
|`get_bundle(scope, directive?)`|The primary read|
|`resolve(text)`|Aliases and mentions to entity ids|
|`traverse(start, steps)`|Follow bounded, typed graph edges, access-filtered at every hop; returns ids and one-line descriptions|
|`stance_history(topic)`|Full record for a topic|
|`get_l1(id)`, `get_l0(id)`|Follow a pointer|
|`get_session(assertion)`|Follow an assertion event to its ordered agent-session trace and audits|
|`search(scope, query, limit?, since?, until?)`|Hybrid retrieval over L1 (embeddings, full text, rank fusion). Full text matches a document's `raw_text` and its distilled summary and outcome, so a distillation is found with no `embed` tier. `since` and `until` (RFC 3339) keep the documents created before `until` and last active at or after `since`; a malformed timestamp or `since` later than `until` is refused as invalid (400, code `invalid_request`). Returns documents, not answers, and `truncated`. See [Search](#search)|
|`watch(scope, filter, after?)`|Subscribe to events on a scope from the latest completed window. Notifications contain handles only. Failed or late windows increase notification age|
|`assert(topic, position, evidence)`|Write a stance as an L0 event. Agents are principals|
|`decide(decision_id, action, stance_id \| gesture_id)`|A person's own ratify, demote or undo of one stance, optionally carried by an agent. Writes the gesture ledger, no L0 event, and calls no model ([The `decide` call](#the-decide-call))|
|`coverage(event_ids)`|Whether Hearsay covers each of up to 100 conversation message events: `pending`, `covered` with the ids of the current documents citing it, or `excluded`. Decided from the published distillation record, the current documents and deletions; holds no state and calls no model ([The `coverage` call](#the-coverage-call))|
|`delete(event_ids, idempotency_id)`|The configured owner of a conversation source deletes messages of it, directly or with that source's agent carrying the request. Every revision of each named message is redacted through the operator deletion, under one deletion record and one `deletion` event, atomically and idempotently. Calls no model ([The `delete` call](#the-delete-call))|

Pinning and topic merges are human actions taken in the tools people already use (see Human feedback loop). So are ratification and demotion there; `decide` is how an agent carries a person's own ratify, demote or undo of a stance.

### The `watch` call

Pass the returned opaque `w1` cursor as `after` to continue in feed order.
Omitting it starts from the authoritative current moment, including the existing
rule that transactions still open then can appear after they commit. A malformed
cursor returns 400. Notifications keep only event, kind, source, time and document
handles, oldest first, at most 100 per response. Source and kind filters, extension
base kinds, hidden Work entities, current ACLs, effective reach and agent subscribe
rights apply before retention. Each retained request binds the authenticated human,
agent, session and trusted authorization stamp. Watch notifications require no
additional audit; following their handles uses the read and audit contracts.

The API registers `api-watches` as required projection work. Preparation captures
a stable feed boundary no later than the distiller's committed cursor and refuses
unfinished distillation in that range. It refreshes retained scope/filter requests
with the existing authorized readers. The candidate history remains separate
until the matching completed window, generation and ownership fence publish.
A small durable control record retains the completed and candidate boundaries;
it contains no notifications or knowledge. Restart can recover the completed
boundary while rebuilding disposable histories from Postgres. A missing or
incompatible completed boundary refuses serving until admitted recovery can
establish it. A failed preparation never advances the completed boundary.

Each serving and preparation bank is independently limited to 128 requests and
8 MiB, with at most 512 notifications per history. At most 128 active watches
wait in one API process; excess calls return 503. Requests unused for 30 minutes
expire on lookup or preparation; refreshing a window does not extend their life.
Retained cursor ranges wait
on local notifications for up to 25 seconds without any Postgres operation,
including reach and session lookup. Private durable generation and authorization
subscriptions supply those wakeups when processes run separately. Request
cancellation and API shutdown release the waiters.

A restart, evicted request or cursor outside retained history uses authoritative
catch-up, labeled `watch_cache_miss` in database accounting. Catch-up stops at the
completed feed boundary, preserves the supplied cursor's committed-transaction
exclusions and pages oldest first. It never moves a cursor to an evicted history's
floor or announces a later unfinished window. Retained idle calls do not repeat
catch-up. Responses include `freshness.generation`, `completed_at` and
`age_seconds`; no completed generation has a zero completion time.

Every protected watch delivery retains the authorization publication permit
through transport write and flush. Revocation or loss of trusted control cancels
active waits and refuses buffered delivery. Deletion and policy redaction epochs
purge both banks, including retained scope/filter arguments, even after a missed
invalidation notification. Refresh preserves each request's admission redaction
epoch and checks it under the watch mutex before storing prepared data.
Authenticated `GET /v1/watch-status` reports local entries, bytes, waiters, limits,
hits, misses and the last observed completed generation without database access.

### Search

Search ranks two halves over the documents the caller may read, then fuses them by reciprocal rank. The access-list, scope and `since`/`until` filters are inside both halves, so a document the caller may not read, or outside the window, never takes a rank and never changes what the response says about itself.

- **Full text** runs under the named `english` configuration over `raw_text` followed by the body's `summary` and `outcome`, one text per document, indexed by one expression index. Both the index and every query name `english`. Words the team wrote and words the distiller wrote both match, which is what lets a deployment with no `embed` tier find a distillation.
- **Similarity** runs over the embedding of `text` where an `embed` tier exists, and is off without one. This is the only model call a search makes.
- **The window** is optional at either end. A document is in it when `created < until` and `last_activity >= since`. The two timestamps are RFC 3339; Hearsay applies the window it is given and reads no dates out of the query.
- **`truncated`** is always present in the response. It is `true` when more documents matched than the response returned, or when either half had a document ranked beyond its candidate cutoff (`SearchCandidates`, 200 per half), which fusion never saw. It is `false` when everything that matched was returned. It is computed in the same statement, without returning extra rows.

The response keeps `documents`, each document with its `score`, and adds `truncated`.

### The `coverage` call

`coverage` is served like every call, as `POST /v1/coverage` and as the MCP tool `coverage`, so both interfaces answer the same request with the same bytes. It takes `event_ids`, 1 to 100 L0 event ids; an empty list, more than 100, an empty id, an unknown field or a malformed body is refused with 400 and code `invalid_request`. It answers `{"results": [{"event_id", "state", "documents"?}]}`: one result per requested id, in request order, the id as it was asked. `documents` is present, sorted and non-empty, only when the state is `covered`.

It answers for the messages of a conversation source (a `conversation.message` event), with exactly one state each:

- **`pending`**: the message is held and no published distillation of its conversation has read its *current revision*. That is the time before the distiller has consumed it from the change feed, while an attempt that failed or was stopped by a restart has not been followed by a successful one, after the message was rewritten while documents built from its older revision remain, and for a message that arrived while an attempt ran and so is not among what that attempt read.
- **`covered`**: the published distillation that read its current revision quotes it in at least one current document the caller may read. `documents` are those documents: the current L1 documents whose `l0_refs` cite it.
- **`excluded`**: Hearsay will not cover it. It was deleted (every revision of its artifact is redacted, or the artifact was retracted); or the published distillation that read its current revision quotes it in no document the caller may read, including when that distillation produced no document; or the id does not name a message, does not exist or is one the caller may not read. The last two are the same answer, byte for byte but for the id echoed back, as everywhere in Hearsay's reads: an excluded result has no other field, so nothing tells a caller which ids exist.

An id superseded by a newer revision of its artifact is answered for the artifact's current revision, the one L0 reads as current, so a rewrite's older id and its newer one answer alike. A message is never `covered` or `excluded` on the strength of a distillation that did not include its current revision: the record names the event id of every revision a distillation read, an event id names one revision, and a rewritten or newly arrived message is not among them until a distillation that read it is published ([the distiller README](../internal/service/distiller/README.md)).

The state is decided from three reads in one snapshot (a read-only repeatable-read transaction): L0's current revision of the artifact and its access list, the completion record the distiller publishes with a conversation's documents (`l1_conversation_distillations`, `l1.Store.ConversationDistillationsReading`), and the current documents whose `l0_refs` cite the revision (`l1.Store.Holders`, over the `l1_docs_l0_refs_idx` index). It never reads job state or a clock, so a queued, running or failed job cannot move an answer, and nothing in it waits on timing.

It is filtered like every read. A message is readable when the access lists of its current revision and of the revision asked for both allow the caller (a conversation source's lists name the owner alone, so a second human and an agent acting for them read nothing of it); a document that cites it counts only if the caller's access list and reach allow it, so a caller whose reach holds none of its documents' entities reads the message as `excluded`. A message with no document yet has no entities to judge reach by, so it is as readable as its access lists say. `coverage` holds no state between calls, writes nothing, and makes no model call, which is why Kern can poll it.

### The `decide` call

`decide` is served like every call, as `POST /v1/decide` and as the MCP tool `decide`, from the one call layer, so both interfaces list it and answer the same request with the same bytes (the HTTP body and the MCP tool result's text content).

**Whose decision it is.** The decision is the human's named in `Hearsay-Principal`, authenticated with that person's bearer token. An agent named in `Hearsay-Agent`, authenticated with its own token, only *carries* it: the gesture is recorded with the human as `principal` and the agent as `carrier` (`l2_gestures.carrier`, shown by `hearsay gestures list` in its table and `--json`). The scope's `ratified_by.principals` is checked against the human, never the agent, so no agent class gains ratify or merge rights, and the steward door stays closed: a human the policy does not allow is refused even when a steward carries the request. An agent whose class writes nothing (observer) may not carry a decision; a worker or above may. A person with no agent decides for themselves and no carrier is recorded.

**What it takes.** `decision_id` (required, opaque, at most 256 bytes) and `action`, one of `ratify`, `demote` or `undo`; `stance_id` for ratify and demote, the id `get_bundle`, `stance_history` and `traverse` serve; `gesture_id` for undo, the number a `decide` answer or `hearsay gestures list` gives. Unknown fields are refused. Ratify and demote apply to that stance alone, which must be live, and change no stance row; the existing standing rule then serves a ratified current stance as `ratified` and a demoted one as `contested` until it is ratified or a newer stance supersedes it. Undo reverses an earlier ratify or demote whichever surface recorded it. Pins, topic merge and split and alias confirmation are not part of this call: a request for them (or any other action) is `invalid` and records nothing.

**Answer.** `{"gesture_id", "action", "stance_id" | "undone_gesture_id", "recorded"}`.

**Idempotency by decision id.** The gesture's event id is derived from the human, the carrier and `decision_id`, under Hearsay's own source, so two people's ids never collide and a different carrier is a different decision. After the arguments and the carrier's class are checked, a decision already recorded under that id with the same content is a *replay*: if the caller can still read and reach its target Hearsay returns the original gesture with `recorded` false and records nothing, without re-checking liveness, undoability or ratify policy, so a retried ratify whose stance has since been superseded, or a retried undo that succeeded, answers the original. A caller who has lost access to the target gets the same `not_found` as for an id that does not exist. The same id with different content is `conflict`. Anything else is a new decision, checked in order: read and reach, the human's policy, then liveness (ratify, demote) or undoability (undo), and recorded under the scope's serial key; concurrent identical requests record one gesture and exactly one answer has `recorded` true.

**Refusals and reason codes.** A refusal after dispatch carries an HTTP status and a body `{"error": message, "code": reason}`, identical over MCP, with one of:

|Code|Status|Meaning|
|---|---|---|
|`not_allowed`|403|the human may not ratify by hand in that scope, or the agent's class may not carry a decision|
|`not_found`|404|no such stance or gesture the caller may read within their reach; nonexistent, unreadable, out-of-reach, and a replay whose target was lost, are one answer|
|`not_live`|409|the stance is superseded, retired or withdrawn|
|`not_undoable`|409|the gesture is already undone, is itself an undo, or is not a ratify or demote (a pin)|
|`conflict`|409|the decision id was used for a different decision|
|`invalid`|400|malformed arguments, an unknown field, or an unsupported action|
|`internal`|500|an unexpected failure inside the call|

A refused request records nothing. Failures every call shares and that happen before a request reaches `decide` — a missing or invalid human or agent credential, an ambiguous header, an oversized body, session and reach resolution — are not `decide` refusals: they keep their existing statuses and `{"error": message}` bodies and carry **no reason code**, so a caller tells them apart by the absence of `code`. The error bodies of every other call are unchanged.

### The `delete` call

`delete` is served like every call, as `POST /v1/delete` and as the MCP tool `delete`, from the one call layer. It is the owner's "forget that" for a `conversation` source, and it reaches nothing else.

**Who may call it.** The person in `Hearsay-Principal` must be the configured owner of the conversation source that holds every event named. They may call directly, or with an agent in `Hearsay-Agent` that the source allows to post carrying the request; the agent is recorded as the deletion's carrier, never authorized as a person, and an agent whose class writes nothing (observer) may not carry. No other source type, and no other person's conversation, is reachable.

**What it takes.** `event_ids` (1 to 100 L0 event ids) and `idempotency_id` (required, opaque, at most 256 bytes). Unknown fields are refused. Any revision's id names the whole message: the artifact is `<conversation>/<exchange>:<role>`, and the owner's words and the answer of one exchange are separate artifacts, so deleting one touches no other.

**What it does.** It is `internal/deletion`'s operator deletion over the named artifacts, applied as one request in one transaction: every revision of each artifact has its payload redacted in place, one deletion record and one `deletion` event under source `hearsay` are written, pins and gestures resting on the events are taken out as an operator deletion does, and a `distill` job is queued for every affected document, which the running distiller rebuilds or removes. The L2 text read from the deleted content is redacted by the existing rebuild once it is no longer current. No model is called.

**One request, one outcome.** Authorization of every named event is checked again inside the transaction that deletes, so a request is applied whole or not at all: a failure after some artifacts are processed leaves none of them redacted and no deletion record. A request naming an event that does not exist, one in a source that is not a conversation source the caller owns, or one in another person's conversation is refused with the one `not_found` answer, whichever it is, and writes nothing, including for the events the caller does own.

**Idempotency.** The deletion's id is derived from the human, the carrier and the `idempotency_id` (`del_` and 128 bits of a hash), the way `decide` derives a gesture id, and the deletion record is keyed by it. Repeating the request, sequentially, concurrently or after the answer was lost, finds the record and answers the original deletion with nothing new written; concurrent first requests race to one record. The same id with a different set of events or a different carrier is `conflict`.

**The answer.** `{deletion_id, deleted, kept}`: the deletion record's id, the ids of every event redacted, and `kept`, which is always `["ids", "times", "kinds"]`: the residue that stays so that a re-sent copy of the message stays deleted. A request whose messages an earlier deletion had already redacted records nothing more and answers that deletion with an empty `deleted`.

**Refusals** carry `{error, code}` with a status, and record nothing:

|Code|Status|When|
|---|---|---|
|`invalid_request`|400|malformed arguments, an unknown field, no or over 100 event ids, a blank or over-long id or idempotency id|
|`not_allowed`|403|the agent's class may not carry a request|
|`not_found`|404|any named event is nonexistent, outside the caller's own conversation sources, or another person's|
|`conflict`|409|the idempotency id was used for a different request|
|`internal`|500|an unexpected failure inside the call|

Failures every call shares before it is dispatched keep their statuses and code-less bodies, as they do for `decide`.

**A deleted message stays deleted.** The conversation source serializes each write of an artifact with the deletion of it, under one per-artifact lock taken inside the transaction that checks whether the artifact was deleted and writes the revision. A queued post of a deleted message, with the same or changed text, writes nothing during replay and resolves its receipt as `{"code": "deleted", "status": "terminal"}` ([docs/connector-contract.md](connector-contract.md#conversation-kern)); a replay that overlaps a deletion either lands first and is redacted by it, or finds the artifact deleted. Once both have finished no readable revision of the artifact exists. Every other source keeps the connector contract's rule that a new revision after an operator deletion is admitted.

## Access control

The private local authorization authority binds security epochs to the loaded
configuration. Protected calls check it before both reusable and authoritative
reads, then reserve response delivery through the actual write and flush.
Permission/deletion changes close new admission and drain prior transmissions
before becoming effective. Watches cancel on invalidation or lost trust.
Disconnected clients, missed messages, pending fences and configuration
mismatches grant no access; completed content generations grant no authorization.

Source access changes and resync requests fence before acceptance. An event whose
connector claims the access Postgres was last verified to hold changes nobody's
access and takes no fence, so reads and watches of the completed window continue
while ordinary events arrive. Claims are made by connector code from a validated
request and compared with durable local evidence; an event without a claim, a new
list in a container, a moved artifact, a deletion and an owed re-sync fence. Derived
processing stages fence changes to effective reach and visibility. Completion
requires durable, checked security evidence; deletion fences persist through the
responsible cleanup lifecycle. After source work the coordinator admits a durable
capture of exact settled source obligations before distillation. After assertion
it admits an authoritative verification of all affected derived ACL provenance.
Both retained and current source ACLs must cover each served grant. Missing or
stale proof retains denial. Retirement checks unchanged security state and current
assignment/ownership atomically; newer obligations remain pending. A pending
deletion refuses reads, replay and other writes but not local acceptance, so events
keep arriving durably while it is completed. Neither an L0
receipt nor a worker completion establishes this proof. The authority refuses serving
across the deployment while any fenced scope remains unproven. See the
[authorization contract](../internal/authorization/README.md).

Configuration and principal/agent policy are immutable within each process.
Direct database or configuration edits require a coordinated stop, drain,
invalidation and restart of serving and mutation participants. One deployment
uses one configuration digest; mismatched peers and retained storage refuse
startup. `hearsay reconfigure` moves retained storage to another configuration
while every service is stopped: pending work, receipts, checkpoints and security
obligations stay, trust starts over, and serving is refused until a window under
the new configuration has verified every source.

Four control points, from cheapest to most involved.

1. Ingest allowlist. Default deny at L0. Public channels, named repos, specified Drive folders, transcripts for tagged meetings. DMs and private channels are never ingested unless listed. What is not in L0 cannot leak.
2. ACL inheritance at L1. Every doc carries the source's access list at ingest and re-syncs on change.
3. Derived-object classification at L2. A stance inherits the most restrictive ACL of any of its evidence. Per-viewer recomputation is a later option if this proves too lossy.
4. Principal-based reads. An API caller authenticates as the invoking human; an agent acting for them also authenticates as that agent. Every read is filtered by the effective principal, the intersection of the agent's grants and the invoking human's. Handles fail closed.

An access list may defer to other sources' containers through a `containers`
entry. A reader must satisfy every distinct access list on the current L0
revisions of every listed container. Missing containers grant nobody access;
mixed public and private lists during a re-sync fail closed. Resolution adds
the canonical list's key to the reader's audience on each read; repository
permissions are never copied into work events at ingest.

A work source's `document` and `decision` records (and those of its owner
source, which records them about the same projects) are L1 documents too. A
document is distilled into `spec` sections about its project's or workstream's
`work:` entity. A decision is built with no model call into one L1 document of
kind and class `decision`, and placed as a topic of its own, about the entity it
belongs to, with one stance whose evidence is that document alone: the tier is
the policy's for the class and the *source* the record was posted to, never for
its author or decider, so an owner source's records ratify under a policy that
says so and the work source's stay inferred. A revision replaces the stance and a
deletion withdraws it. Whether a decision is superseded is read, not stored: it
is superseded exactly when another held decision of the project names it, in its
latest revision, as the one it replaces. Both sources of a pair place under one
serial key, so their order and concurrency decide nothing. See the
[connector contract](connector-contract.md#documents-and-decisions-on-the-work-source)
and [authority by source](config.md#authority-by-source).

Work entities are visible only to readers who can read their artifact's current
document, as well as reach the entity. Before distillation, after deletion, or
when access is lost, resolution omits them and scoped reads answer as for a
nonexistent entity. Repository privatization changes that visibility without a
work-source repost.

An earlier revision of an artifact is read under its current revision's access list as well as its own: narrowing who may read an artifact takes its earlier L0 revisions with it.

Scopes filter for relevance. ACLs grant permission. They are never the same mechanism.

Agent classes:

|Class|Read|Write|
|---|---|---|
|observer|scoped L3 and L1|none|
|worker|scope plus linked code entities|`assert` (proposals)|
|orchestrator|multiple scopes|`assert`, subscribe|
|steward|all ingested|ratify, merge topics (human-only by default; the class exists so the door is there, closed)|

A class's rights are the agent's own. An agent that *carries* a person's decision through `decide` does not exercise them: the decision is the human's, the scope's ratify policy is checked against the human, and the agent is only recorded as the carrier. Any class that writes (worker and above) may carry; an observer may not. No class gains ratify, demote or merge authority from carrying.

Every bundle response and authenticated session handle call durably appends its
own audit to the local inbox before a protected response can be transmitted.
Append atomically checks the response's original security stamp; a delayed
append cannot cross deletion admission. Storage failure withholds the response.
Each record retains the human and agent attribution, class, session and source,
closed human-only ACL, returned ids and filtering counts. A bundle audit hashes
the exact response bytes. Audits contain no query text, source content, prompts
or completions. Refused handles retain their status and omit target/returned ids.

The owner replays captured audits in sequence during admitted housekeeping,
after security/deletion reconciliation. Later arrivals remain above the fixed
cutoff for a later window. The ordinary L0 receipt transaction commits the event
and replay ledger together; retries after an uncertain commit or lost local
outcome reuse the original receipt and event identity. Each appears once
logically in Postgres. Replay retains security mutation fencing through commit
and local outcome, rechecks local deletion outcomes and refuses removed
provenance. Deletion also tombstones pending audit residue. Session traces and
evaluation see replayed audits ordered by occurrence time, preserving attribution
when an agent's next action reaches Postgres before its audit.

## Deletion and provenance

L0 is append-only, but deletion is required (a pasted secret, a departed employee's data, a legal hold). Deletion writes a tombstone, then walks provenance forward. `l0_refs` on L1 and `evidence` on L2 give the full fan-out. Affected L1 docs are re-distilled without the deleted event; affected L2 objects are re-run. If a stance changes as a result, that is recorded as a supersession so nothing flips silently.

A deletion at the source arrives as a tombstone and only hides what it covers. A deletion from Hearsay is an operator action, `hearsay delete --apply`, and it is the one exception to append-only: the covered L0 rows keep their id, source, artifact, kind, time and ACL, their payload content is redacted in place, and Hearsay records the deletion as its own action rather than the source's.

Both kinds of deletion rebuild the same way: the affected L1 documents are re-distilled or deleted, and each stance resting on them is superseded, by a withdrawal when none of its evidence is left. Only an operator deletion also takes the derived text: a stance written before it rebuilt the stance's document has its position redacted once it is superseded, and a topic whose opening document it deleted, and which no surviving document supports, has its name redacted. Ids and supersession edges stay, so `stance_history` still shows the withdrawal. The owner of a conversation source can also delete its messages through the API's `delete` call ([The `delete` call](#the-delete-call)), which is the same operator deletion applied to the artifacts a request names, and closes the source against them. Every deletion is a durable record of what it covered and what it rebuilt; `hearsay delete list` and `hearsay delete show <id>` read it, including whether every rebuild job has finished.

## Configuration

A repo, applied like GitOps. The schema is [config.md](config.md); what follows
is what each part is for.

- `sources/` connector configs: channels, repos, Drive folders, refresh cadence.
- `scopes/` named bundles of sources (Cerebras-style projects) and the tracker mapping for `tracker_item` entities.
- `principals/` identity mapping. `kyle` is Slack U123, GitHub kpenfound, kyle@..., and a calendar attendee. Without this, stances have no consistent author and authority cannot be checked.
- `code/` entity seeds: CODEOWNERS import, path patterns, initial aliases.
- `authority/` which principals and sources can produce ratified stances, per scope.
- `llm/` which provider and model answers each of the three model tiers. Credentials are not here; they come from the environment.

Adoption dies at the config step if identity mapping and connector onboarding are not near-zero effort. Defaults should cover a GitHub-plus-Slack team with a single file.

Configuration is read once, at startup: a change to it is a deploy, and every process reports the digest of what it read.

## Architecture and deployment

One Postgres with pgvector and full-text search holds all four layers. Vectors are an index on the L1 table, not a separate store. L2 is relational with recursive CTEs for hierarchy and supersession; it is small and shallow enough that a graph database is not warranted at the start, and the layering allows moving L2 alone later.

Accepted asynchronous work is held in a connectors-owned bbolt inbox on retained
local storage. Its transaction commits and syncs before returning a receipt;
Postgres remains authoritative for every knowledge layer. Stable owner/kind/identity
keys deduplicate producer retries, and cursor/resync changes can commit atomically
with accepted work. Unresolved work survives restart and retention, with explicit
refusal on capacity or storage failure.

Separate API, worker and source-sharded connectors processes use authenticated
private clients instead of opening the embedded database. The owner has one
exclusive writer lock and a listener distinct from public routes. Messages bind
to the deployment, configuration digest and protocol version. Durable cutoffs,
versioned stage/completion and invalidation state, monotonic ownership fences and
projection prepare/publish messages provide coordination storage; stage owners
decide their business completion barriers. See
[durable owner configuration](config.md#durable-owner-and-private-clients) for
storage, identity, private connectivity, retention and recovery requirements.

Supported packaging runs one process per role. Only connectors mounts retained
inbox storage; separate services reach its authenticated private listener. Root
filesystems are read-only and the owner's private directory is writable by its
uid. Named volumes/PVCs survive replacement, with exclusive file ownership and
Recreate rollout. All old participants stop before a protocol replacement.
Retained-volume recovery preserves accepted work and the active cutoff; storage
loss is a distinct incident. Back up Postgres together with the stopped inbox,
configuration and deployment identity. Drain and compatibility requirements for
rollback are in [the operator guide](deploy.md#drain-and-rollback).

The inbox owner hosts the processing coordinator on UTC quarter-hour boundaries.
Each window retains its identity, fixed cutoff and stage progress across restart.
Captured ingestion must have confirmed committed or permitted terminal outcomes
before source collection, exposure/resync and downstream processing are admitted.
Source-generated emissions commit through receipt replay in the same window;
unrelated later arrivals remain pending. Distillation, assertions and
housekeeping run consecutively. Deferred or failed work retains the active
window for admitted recovery; an overrun cannot admit an overlapping batch.

Authoritative replay and worker writes reserve commit admission durably before
taking a deployment-scoped shared PostgreSQL transaction lock. Admission is
rechecked under the lock and immediately before the outer COMMIT, and the lock
lasts through COMMIT/ROLLBACK. Ownership or assignment replacement closes local
admission first. Outstanding or uncertain reservations require the matching
exclusive PostgreSQL lock through the durable replacement; a transaction already
eligible may finish before replacement becomes effective. Reservation-free
ownership stays local. Incomplete handoffs and uncertain transactions survive
restart without expiry; unavailable recovery leaves admission blocked and local
status reports `ownership_commit_recovery`. See the
[commit and handoff contract](../internal/control/README.md#exclude-authoritative-commits-during-handoff)
for lock order, private retries and protocol-compatible drain requirements.
Ownership fencing does not replace authorization or deletion scope fencing.

Projection participants register bounded preparation through the private control
boundary. A completed generation publishes in one local transaction only after
pipeline and registered preparation barriers succeed. Failed preparations leave
the previous completed generation current. Consumers stage data by generation
and observe its publication marker before exposing it. A content generation
never establishes permission. Local status includes cutoff, stage, failure,
retry, backlog, overrun and the last successful generation's age. The command
`hearsay window-status` reads that status without Postgres. See
[the coordinator contract](../internal/window/README.md) for admission and recovery.

Four processes:

- Connectors. One process can host multiple source instances; `--source`
  selects which configured ones it hosts. Push where the source supports it (Slack Socket Mode, GitHub webhooks, Drive change notifications), poll otherwise. Write L0 only.
- Distiller. L0 to L1. Stateless, parallel, retryable. Cheap model. Distillation is debounced per document in the queue, with `HEARSAY_DISTILL_QUIET` (default `30s`, `0` disables) and `HEARSAY_DISTILL_MAX_DELAY` (default `5m`, measured from the first enqueue). The pump enqueues in the transaction that saves its feed cursor, so `watch` withholds events while a distill job is unfinished. Operator deletion and waiting GitHub commands expedite pending distillation; later events never postpone an already-due job.
- Assertion worker. L1 to L2. Serialized per scope. Better model, low volume.
- API. Bundle assembly, MCP and HTTP endpoints, interface adapters, audit.

Distiller and assertion services wait on the private control boundary for bounded
stage assignments. Feed pumps, hierarchy/reaction/command followers, entity seeding,
sweeps, job retries and queue maintenance access Postgres only during admission.
Their feed cursors commit with the jobs or graph updates they imply. Active job
attempts retain heartbeats, per-key serialization and lease-checked write
transactions. Drains include initial debounce deadlines in the same stage and
report committed progress, deferred retry times or failures. The coordinator
admits recovery; workers hold no Postgres listener or background polling loop
between assignments. Losing admission cancels and joins all owned processing
before a completion can be reported.


Self-hosted per organization. Containers, one compose file to start, and a Helm chart for Kubernetes.

Connectors are plugins. A third party ships a module that emits L0 events in the standard shape plus a source config entry, and its data is searchable and distillable with no special handling elsewhere.

## Human feedback loop

L2 will be wrong on a regular basis. Correction has to be one gesture in the tool the person is already in: an emoji reaction to ratify a stance, `/hearsay pin` on a thread, `/hearsay merge` on two topics, a reaction that demotes an inference. If correcting requires opening a separate UI, no one will.

Discord and Slack reactions, chat slash commands and GitHub `/hearsay` issue or PR comments enter L0 as source events. Connectors describe their actor, target and command data, but do not interpret them, resolve principals or write L1/L2. For reactions and GitHub commands, the assertion worker follows the L0 change feed and enqueues a durable `assert` job targeted at `gesture:<source event id>` under the scope's existing serialized key. Replays collapse to the same target; the gesture record and L2 writes commit together. Removing a reaction or deleting a command reverses its gesture, subject to topic-operation undo rules. A GitHub command edit does not run a second command. The worker, or for a chat slash command the process that receives it (below), maps the source actor to a configured human principal and checks the scope's `ratified_by.principals`; unmapped or unauthorized gestures make no L2 change. Reactions on an original Discord or Slack message apply to every live stance drawn from its L1 thread or burst; GitHub ratify and demote commands apply to every live stance drawn from the issue or PR. Demotion serves a stance as `contested` until an authorized ratification or a newer stance supersedes it. Pins anchor the target's L1 document; merge uses the topic-operation ledger.

The API's `decide` call ([The `decide` call](#the-decide-call)) is a fifth way in for ratify, demote and undo, and the one an agent can carry for a person. It names one stance by id, not documents, so it applies to that stance alone; it records through the same gesture ledger, under the same serial key and the same policy check against the human, but writes no L0 event, takes no model or Jev call, and records the human as principal and the carrying agent, if any, as the carrier. A decision is idempotent on a caller-supplied decision id (a replay returns the original gesture with `recorded` false), and refusals carry the reason codes the table above lists. Topic merge and split, alias confirmation and pins stay with the tools above.

Hearsay answers only commands a person explicitly issued. Reactions receive no reply. An HTTP interaction adapter in the API runtime verifies Discord requests with the configured application public key, ingests the command as L0, applies it through the gesture or topic-operation ledger under the scope's serial key, and sends an ephemeral answer with the result or refusal using the interaction token within Discord's three-second deadline; when the work takes longer it defers the ephemeral answer and edits it in once done. A connector that receives chat commands itself parses each one and hands it to the connector runtime, which records it as L0, applies it the same way and returns the result for the connector to answer ephemerally; a read-only source's commands are neither recorded, applied nor answered. Every receiving process applies a command through one shared applier, and a command whose process dies mid-command is not retried. It uses the configured bot token to register commands, never to post channel messages. The adapter performs the L2 autocomplete read under the invoker's mapped principal; `/hearsay merge` offers only topics the invoker can read. For GitHub, the assertion worker posts one result-or-refusal reply comment per command using the configured source bot/app `secrets.token`, with issue and PR comment write permission. A durable reply record keyed by the source command event and source-comment reconciliation prevent duplicates on retry. Hearsay makes no other source writes and posts nothing unprompted.

Command events and Hearsay-authored replies are control traffic, not team content: they are excluded from L1 distillation, including the webhook echo of a GitHub reply. The echo cannot become a new command.

A source may opt out of all of this with `read_only: true` in its configuration, so that Hearsay never needs write access to it. It is still ingested in full, but its reactions are not gestures, its `/hearsay` comments are ordinary content and are distilled like any other comment, Hearsay registers no slash command for it and answers none, and nothing is posted to it: the write-back exception for command answers does not apply to that source. People on a read-only source correct L2 through `hearsay gestures` and `hearsay topics` instead.

## Evaluation

Log every bundle and what the consumer did next.

- Drill-down rate per bundle section shows what the bundle is missing.
- Conflict-flag precision shows whether stances are trustworthy.
- Time to ratification shows whether humans are engaging.
- Topic merge and split rate shows how often L2 is wrong.

Without these the distillation is just confident.

`hearsay eval [--since] [--until] [--scope] [--json]` prints the metrics over a window, as aggregates and scope and topic ids only: never a stance position, a topic name, L1 text or an L0 payload. The two metrics that need only the L2 ledgers come from them:

- **Time to ratification** comes from the stance history and the gesture ledger (`l2_stances`, `l2_gestures`), with standing computed by the same rule every read serves under the authority configured now, not from the tier stored on a stance row. Each topic, as the topic ledger makes it now, is replayed over what was recorded before the window's end: the stances written, the ratifications and demotions in force, and each document's artifact class as L1 holds it from the moment the assertion worker read that version. The clock starts the first time the topic stands at a stance that is not ratified and stops the first time it stands ratified after that, by a person's ratification or by evidence `ratified_by` ratifies on its own. A topic counts in the window its clock started in; the median and p90 are over those that stopped before the window's end, and the share still unratified is over all of them.
- **Topic merge and split rate** comes from the topic ledger (`l2_topic_operations`): the merges and splits recorded in the window, divided by the topics the assertion worker opened in it. An undone operation still counts, and how many were undone is reported beside the count.

The other two come from L0: the `audit` events the API writes under source `hearsay` for each bundle it serves (with the ids each section served) and for each handle call made in a session (with the ids it targeted and returned), and the `next_action` events a consumer posts to its agent source after a bundle. They are read in the order they happened in the window, and only bundles linked to a session count; the bundles served in the window with no session are reported as excluded.

- **Drill-down rate per bundle section** comes from the bundle and handle audits. For each of `scope.entities`, `anchors`, `stances`, `recent`, `open_questions` and `conflicts`, it is the share of the bundles that served anything in that section where a later handle call in the same session followed one of its ids — a `get_l1`, `get_l0` or `stance_history` on it, or a `search` within it — before the next bundle on that scope in that session. The `search` and `resolve` calls in that stretch that returned no id the bundle served are counted apart, as having looked beyond the bundle: they are the clearest sign of what it is missing.
- **Conflict-flag precision** comes from the verdicts in the next actions, each attributed, as `get_session` attributes it, to the latest bundle on its scope in its session before it: `real / (real + spurious)` over the conflicts that bundle flagged and the consumer judged. Coverage, the judged conflicts over all those session-linked bundles flagged, is printed beside it so a small sample shows. Beside them are the shares of next actions that `asked`, `proceeded` and `asserted`, and how many had no bundle to follow.

## Relationship to existing work

Agent memory layers (Mem0, Zep/Graphiti, Letta, Cognee, Neo4j Agent Memory) persist what an agent saw across sessions. They are agent-centric, do not ingest team communication, and have no stance or decision model. Enterprise knowledge systems (Cerebras Knowledge, Onyx, Glean) federate sources into search and stop at L1. Hearsay borrows Cerebras' one-table ingest, thread distillation, and hybrid retrieval for L1, and Neo4j's idea that agent reasoning is itself memory for L0. The stance history, provenance-driven deletion, and permission-filtered bundles are the parts nothing else does.

## Open questions

- Entity hierarchy rules: settled, and summarized under [Entities](#entities).
