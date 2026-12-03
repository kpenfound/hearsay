# The connector contract

What a source module must produce for Hearsay to ingest it, and the interface it
implements. This is the adoption boundary: a connector plus a `sources/` config
entry is the whole of what a third party ships, and everything above L0 — search,
distillation, the graph, bundles — then works on that source with no code that
knows it exists.

This document is normative and complete on its own. It is the specification for
`internal/connector`; where the two disagree, that is a bug in one of them.

Read [design.md](design.md#l0-events) for what the layers are, and
[design.md#access-control](design.md#access-control) for why ingest is default
deny.

## What a connector does, and what it must not

A connector turns one source into L0 events. That is all it does.

- It writes **L0 only**, through the sink it is given. It never writes L1, L2 or
  L3, never calls a model, and never decides what an event means.
- It **describes**, it does not **interpret**. It reports the identities a source
  gave it; it does not decide that a GitHub login and a Discord user are the same
  person (that is the identity mapping).
- It reports the source's access list as it found it. It does not compute who may
  read anything.
- It emits everything it is allowed to and nothing it is not. What may be
  ingested is config, not a judgement the connector makes.

This includes Discord and Slack reactions and slash commands and GitHub `/hearsay`
issue or PR comment commands. Their source actor, target, event identity and
command data are described in L0. The assertion worker's L0 change-feed
follower interprets reactions and GitHub commands after mapping a human
principal and checking the scope's `ratified_by.principals`. A chat slash
command is applied by the process that receives it — the API's Discord
interaction adapter, or the connector runtime for a connector that receives
commands itself ([below](#chat-commands)) — through one shared applier, with
the same checks, under the same serial key.
The connector itself still interprets nothing: it parses the request, and
the runtime records and applies it.
Unmapped or unauthorized gestures make no L2 change. The worker enqueues an
idempotent `assert` job targeted at
`gesture:<source event id>` under the scope's existing serial key, shared with
L1 assertion jobs and topic operations. The gesture record and L2 writes
commit together. A reaction removal or command-comment deletion reverses the
gesture under the same key. A GitHub command edit does not execute it again.

The only source-write exception is an answer to a command the person issued.
Reactions receive no reply. The API runtime's HTTP Discord interaction adapter
verifies with the configured application public key, ingests the command as L0
and answers ephemerally with the interaction token within three seconds (or
defers an ephemeral answer and edits it in when the work completes); the
configured Discord bot token registers commands and is never used for channel
replies. That adapter,
not the connector, reads L2 for autocomplete under the invoker's mapped
principal, and merge choices are limited to topics the invoker can read. A
connector that receives chat commands answers each one ephemerally, through
the source, with the result the runtime hands back, and with nothing else. For
GitHub, the assertion worker uses the configured source bot/app `secrets.token`
with issue and PR comment write permission to post one result-or-refusal
reply per command. A durable record keyed by the command event and
source-comment reconciliation prevent duplicates on retry. No runtime
component sends any other source write or anything unprompted. Commands and
Hearsay-authored replies, including a GitHub reply's webhook echo, are L0
control traffic excluded from L1 distillation; the echo cannot become another
command.

A source configured `read_only: true` opts out of that exception
(`SourceConfig.ReadOnly`, [config](config.md#sources)). It is ingested exactly
as it would be otherwise, and its credentials need no write access, but nothing
reads its reactions as gestures, no command is registered or answered for it,
and nothing is posted to it. The runtime refuses a command such a source's
connector hands it, recording nothing, and the connector answers nothing. A
connector that would describe a comment as a
`command` describes it as the ordinary content it then is, and does not declare
`command` in its descriptor. A connector that never writes, which is every
connector, starts and reports health on read-only credentials.

## The event

An event is one thing that happened at one source.

```json
{
  "id": "evt:github-acme:acme/api#12:comment:998",
  "source": "github-acme",
  "native_id": "acme/api#12:comment:998",
  "kind": "message",
  "time": "2026-09-09T12:00:00Z",
  "payload": { "...": "..." },
  "acl": [{ "kind": "public" }]
}
```

| Field | Type | Required | Meaning |
|---|---|---|---|
| `id` | string | derived | Hearsay's id, a pure function of `source` and `native_id`. A connector may omit it; ingest stamps it. |
| `source` | string | yes | The configured source instance the event came from. |
| `native_id` | string | yes | The source's identity for *this observation*. Ingest is idempotent on it. |
| `kind` | string | yes | What the event is: a core kind or a `<vendor>.<name>` extension. |
| `time` | RFC 3339 timestamp | yes | When the artifact happened **at the source** — not when Hearsay saw it, and not when this revision of it did. Every revision of an artifact carries the same value. |
| `payload` | object | yes | The standard metadata below, plus anything else under `native`. |
| `acl` | array | yes, non-empty | Who may read it, as the source described it. |

### Source ids

`source` is the id of a *configured source instance*, not a vendor: `github-acme`
and `github-oss` are two sources served by one connector type. It is the unit the
ingest allowlist works in, it appears in every event id, and it is not renamed
after ingest has started.

A source id is 1–64 bytes of lowercase letters, digits, `-` and `_`, starting with
a letter or a digit. `connector.ValidSourceID` is that rule, and it is exported
so that configuration rejects a bad id where it is written rather than when the
connector is built from it.

### Event ids

```
evt:<source>:<native_id>
```

with every byte of `native_id` outside `A–Z a–z 0–9 - . _ ~ : @ / # + = ,`
percent-encoded as `%XX` with uppercase hex — including `%` itself. Source ids
contain no colon, so the id splits on its first two and the native id comes back
byte for byte.

The id is **derived, not assigned**. Two consequences the rest of the contract
rests on: a connector that re-emits an observation produces the same id, and
anything holding an id (a bundle's provenance pointer, an L1 doc's `l0_refs`) can
recover the source and native id without a lookup.

A `native_id` is at most 512 bytes. An event id is longer than that, because
encoding turns one unsafe byte into three: the bound is
`len("evt:") + len(source) + 1 + 3 × 512`, at most **1605 bytes** for the longest
source id. Size the column from that number, not from the native id's limit — a
512-byte native id of non-ASCII text is legal and produces a 1551-byte id.

### Kinds

Every kind above L0 is written against the core vocabulary. Use a core kind
wherever the source has something that behaves like one.

| Kind | What it is | Author required | Title or text required |
|---|---|---|---|
| `message` | A chat message, or a comment on anything | yes | no — a message may be nothing but an attachment |
| `thread` | A container for messages | yes | yes |
| `reaction` | An emoji reaction; the human feedback loop reads these | yes | no |
| `issue` | A tracker item | yes | yes |
| `pull_request` | A change proposal | yes | yes |
| `review` | A verdict on a change proposal | yes | no — an approval may carry no body |
| `review_comment` | A comment anchored in a diff | yes | yes |
| `commit` | A commit on a watched branch | yes | yes |
| `document` | A wiki page, a design doc, a Drive file | yes | yes |
| `transcript` | A meeting transcript | no — the source may not name an owner | yes |
| `agent_session` | An agent session starting or ending | yes | no |
| `agent_turn` | One turn of an agent session | yes | yes |
| `tool_call` | A tool call an agent made | yes | no |
| `next_action` | A consumer's action after a bundle | yes | no |
| `assertion` | A stance written through `assert` | yes | yes |
| `audit` | A bundle served or a session's handle call: who asked and ids served | yes | no |
| `tombstone` | An artifact deleted at the source | no | no |
| `deletion` | L0 events an operator deleted in Hearsay | yes | no |
| `command` | A command a person gave Hearsay in a source, such as a Discord slash command or a GitHub `/hearsay` comment; control traffic, never distilled | yes | no |

`assertion`, `audit` and `deletion` are written by Hearsay itself rather than by
a connector, under source `hearsay` (`connector.SelfSource`). They are in the
vocabulary because they are L0 events like any other. A `deletion` is not a
tombstone: it records that an operator redacted events with `hearsay delete
--apply`, or that a conversation source's owner did with the API's `delete`
call, and it hides nothing by its own `target` — the redacted
rows carry the deletion that hid them.

A `command` is written under the source it was given in, by the runtime
component that received it: a Discord slash command by the API's interaction
adapter, a chat command a connector receives by the connector
runtime when the connector hands it over ([chat commands](#chat-commands)),
and a GitHub `/hearsay` comment, which arrives with the comment
webhook, by the GitHub connector. Hearsay's reply to a GitHub command
is `github.reply`, based on `command`. The distiller reads no document from
either, and leaves both out of the conversation they hang off.

**Extension kinds.** (The conversation source's `conversation.message`, based on
`message`, is one: see [Conversation](#conversation-kern).) A source with something genuinely different emits
`<vendor>.<name>` — two lowercase words separated by a dot, `figma.file_comment`,
`jira.sprint_change`. The vendor prefix keeps two connectors from meaning
different things by the same word. An extension kind **must** set
`payload.base_kind` to the core kind it behaves most like: that is what lets the
distiller handle a kind it has never heard of, and an extension kind without one
is rejected. The per-kind requirements in the table above are those of the base
kind.

Extending is the exception. If a source's artifact reads like a comment, it is a
`message`.

### Payload

`payload` is one JSONB column. Its standard fields are the same for every source,
so that the distiller works on a new connector's events with no code that knows
about it. Everything else the connector wants to keep goes in `native`.

| Field | Type | Required | Meaning |
|---|---|---|---|
| `artifact` | string | yes | The source's **stable** id for the thing this event is about, with no revision in it. Every revision of an artifact, and any tombstone for it, carries the same value. |
| `base_kind` | string | on extension kinds | The core kind an extension kind behaves like. Must be empty on a core kind. |
| `container` | object | yes | `{kind, native_id, name?}` — the repository, channel, direct message or folder the artifact lives in. |
| `url` | string | where one exists | The permalink a human would follow. |
| `title` | string | where one exists | The artifact's own title: an issue title, a document name, a thread name. |
| `text` | string | where there is any | What a human reads in the source, as plain text or markdown, with the source's markup left alone. This is the distiller's input. |
| `state` | object | no | `{core, native?}` — the artifact's state as stated by its source. Valid only on root events of kind `issue`, `pull_request` or `document`, or extension kinds with one of those as `base_kind`. See below for values and limits. |
| `author` | identity | see the kind table | Who produced the artifact, as the source names them. |
| `participants` | array | where the source lists them | `[{identity, role}]`, role one of `author`, `reviewer`, `attendee`, `agent`. |
| `mentions` | array of identities | where the source resolves mentions | Identities the text refers to. |
| `links` | array of strings | where the source gives them | URLs the artifact carries, verbatim. L1 turns them into typed references; a connector does not. |
| `parent` | artifact id | where there is a parent | The thing this one hangs off: the issue a comment is on, the message a reply answers. |
| `thread` | artifact id | where there is a thread | The root of the conversation, which is what the distiller assembles a thread from. On a two-level source it equals `parent`. A channel message that replies name here heads a conversation of its own, as well as belonging to its channel's. |
| `part_of` | artifact id | where the source has a hierarchy of items | The item this one is part of in the source's own hierarchy: a sub-issue's parent issue. It is not a conversation — nothing is assembled from it — and it may name an artifact in another container of the same source. An item with no parent leaves it out. |
| `paths` | array of strings | where the artifact is a change to files | The repository paths the change touches — a pull request's changed files, and the name a renamed file had — relative to the repository root. Sorted, without duplicates, at most 300 (`connector.MaxPaths`). Names only: never a diff, a patch or file content. |
| `paths_truncated` | boolean | when `paths` was cut | The change touched more paths than `paths` holds. |
| `touches` | array of objects | no | `[{source, project, paths?}]` — repositories and optional repository-relative paths touched by this artifact, independently of its own source and container. Any connector and event kind may set it. At most 16 entries and 300 paths in total across entries. Each `source` is a valid source id and each `project` is the repository's non-empty stable container id. |
| `revision` | object | exactly when `native_id` is `artifact@<token>` | `{token, edited_at?}`: `token` is that token, and `edited_at` is when *this revision* came about, which is what orders an artifact's revisions — see idempotency below. |
| `target` | artifact id | on tombstones only | The artifact the tombstone retracts. |
| `native` | any JSON | no | The source's own object, verbatim. L1 reads pull-request merge state here for its artifact class; nothing the fields above ask for may be hidden in it. |

`state`, when present, requires a `core` with exactly one of these five values:

- `proposed`: described but not started;
- `started`: being worked on;
- `blocked`: started but waiting on something;
- `completed`: done;
- `abandoned`: stopped and not done.

The vocabulary is fixed and has no extension mechanism. A source maps its own
states onto it and may include its original label as `state.native`: 1–64 bytes
of valid UTF-8, kept verbatim, including whitespace. Omit `native` when there
is no label; an explicitly empty label is invalid. For example:

```json
"state": {"core": "started", "native": "In review"}
```

Omitting `state` means the source states none; Hearsay infers none from text
or model output. Validation refuses a missing or unknown `core`, an invalid
`native`, or `state` on any other kind, including messages and comments,
commits and transcripts (and extensions based on them). Kind determines the
root rule; a child's state is not its parent's. A state change is a content
change, so it requires a new revision even when nothing else changes. L1
copies the root's state into its envelope without involving the model.

`parent`, `thread`, `part_of` and `target` reference **artifact ids**, never
native ids: a comment hangs off an issue, not off one revision of it.

`part_of` is part of what an observation says, like any other field: an item
moved to another parent, or taken out of one, is a new revision, and the
current revision's `part_of` is where the item sits now. L2 reads it for the
tracker hierarchy.

`paths` is what L1 links a change to code entities by: the document references
every entity in `code/` whose path patterns match one of them, in the
repository the change is in. It is bounded so that a revision of a change that
touched ten thousand files is not ten thousand names in L0. A connector puts the
list in shape with `connector.BoundPaths`, which sorts it, drops duplicates and
anything validation refuses, and keeps the first 300 of that order, so what is
kept does not depend on the order the source listed the files in; a connector
that stops reading the source's list early sets `paths_truncated` too. Like
`part_of`, the list is part of what an observation says: a push that changes
what a pull request touches is a new revision with the new list.

`touches` names repositories explicitly, unlike `paths`, which refers to the
event's own repository. For example, an artifact in a planning source may carry:

```json
"touches": [
  {"source": "github-acme", "project": "acme/api", "paths": ["internal/retry.go"]},
  {"source": "github-acme", "project": "acme/web"}
]
```

L1 turns each entry into deterministic `system` references to the repository's
`code:` project entity, when it exists, and to the code entities whose path
patterns match the paths, most specific first. The named repository need not
have been ingested yet; a missing code entity produces no reference. Omitting
`paths` still references the repository's project entity. The 300-path bound
is across all `touches` entries, separate from the bound on `payload.paths`;
`paths_truncated` describes only `payload.paths`. A change to `touches` needs a
new revision like a change to any other payload field.

Container kinds are `repository`, `channel`, `dm`, `folder` and `workspace`; a source
with a container of another sort may use another lowercase word. `workspace`
means the source itself, for a source with no smaller boundary. The container's
`native_id` must be the source's stable id — a repository's full name, a channel
id, a folder id — because it is what the ingest allowlist matches. Never a
display name.

### Identities

```json
{
  "source": "github-acme",
  "kind": "user",
  "native_id": "MDQ6VXNlcjE=",
  "handle": "kpenfound",
  "display_name": "Kyle Penfound",
  "email": "kyle@example.com"
}
```

`kind` is `user`, `bot` or `agent` — authority differs between them.

`native_id` must be the source's **stable** id: a Discord snowflake, a GitHub
node id, a Google account id. Never a login, a display name or an email: those
get renamed, and an identity mapping keyed on one breaks silently when they do.
`handle`, `display_name` and `email` are set where the source gives them, as
hints for whoever writes the mapping; they are never the key.

A connector emits identity **hints** and stops there. It does not mint Hearsay
principal ids, does not decide that two sources mean the same person, and does
not drop an event whose author it cannot place. The resolver maps
hints to principals and records the ones it cannot, so that a person can map them
later.

### ACL entries

`acl` is who may read the event, as the source described it at ingest. L1
inherits it, and L2 derives from it. It is **never empty**: an event nobody may
read cannot be read back, which is a bug rather than a private event, and ingest
rejects it.

| `kind` | Fields | Means |
|---|---|---|
| `public` | — | Every principal Hearsay knows may read it. |
| `group` | `source`, `native_id`, `label?` | The members of a source-native group: a channel's members, a repository's collaborators, a Google group. |
| `identity` | `source`, `native_id`, `label?` | One identity, for an artifact shared with a person rather than a group. |
| `containers` | `native_id`, `containers` | Defer access to every listed source container's current access lists, resolved when the reader is built. |

`public` is scoped to the organisation running Hearsay, never to the internet: a
public GitHub repository is `public` because everyone in the organisation may
read it, not because anybody may.

Group membership is **not** resolved by the connector. The entry names the group;
access control resolves it at read time against the identity mapping. A connector
that expands a group into a list of identities has frozen a membership list that
will be wrong by next week.

Entries are additive: a principal matching any entry may read the event.

The `containers` entry carries a non-empty list of at most 16 objects, each
`{source, native_id}`. Each `source` is a valid source id and each `native_id`
is the container's non-empty stable id. The entry itself has no `source`.
Its `native_id` is the lowercase SHA-256 hex digest of the canonical list:
sort by `(source, native_id)` in byte order, remove duplicates, then encode as
compact JSON, with each object's fields in `source`, `native_id` order and
standard Go `encoding/json` string escaping. Use
`connector.CanonicalContainers` to build the canonical list and key; validation
recomputes the key and rejects a mismatch. Empty lists, more than 16 input
entries (including duplicates), and invalid source ids are rejected too.
`containers` arrays belong only on entries of kind `containers`.

```json
{
  "kind": "containers",
  "native_id": "538b0d065ce23ef471fb6486d61e24e858d8e7ed8b9e251ce4db01ec7deb6b6e",
  "containers": [
    {"source": "github-a", "native_id": "acme/api"},
    {"source": "github-a", "native_id": "acme/web"},
    {"source": "github-b", "native_id": "acme/api"}
  ]
}
```

This entry has **all-of** semantics inside it: the reader must satisfy every
distinct access list carried by the current L0 revisions in every listed
container. Satisfying an individual list uses the usual additive grants for
`public`, `identity` and `group`, checked against the reader's base audience.
A container with no current revisions satisfies nobody. If any container or
any of its current lists cannot establish access, the entry grants nothing.
During an ACL re-sync
after a repository goes private, the private group is already among those
lists, so the rule fails closed even while public revisions remain.

Resolution runs once when the reader is built. A satisfied entry adds only
`{kind: "containers", native_id: "<key>"}` to the reader's audience; that
audience entry never carries the `containers` array. The connector emits the
reference, and repository access lists are **never copied at ingest**. Access
therefore follows the listed containers' current access without reposting the
referring artifact.

### Validation

Ingest rejects an event that breaks any of these, and a rejected event is a bug
in the connector rather than something to retry:

1. `source` is a well-formed source id.
2. `native_id` is non-empty, at most 512 bytes, and contains no whitespace or
   control characters.
3. `id`, if set, is the id derived from `source` and `native_id`.
4. `kind` is a core kind or a well-formed extension kind.
5. `time` is set.
6. `acl` is non-empty and every entry is well formed.
7. An extension kind carries a `base_kind` that is a core kind; a core kind
   carries none.
8. `payload.artifact` is non-empty, and `native_id` is either `artifact` or
   `artifact@<revision>`.
9. `payload.container.kind` and `payload.container.native_id` are non-empty.
10. The kind's author and content requirements are met.
11. Every identity has a well-formed source, a non-empty `native_id` and a known
    kind; every participant has a known role.
12. A tombstone has a `target`, and it is not the tombstone's own `artifact`;
    nothing else has a `target`.
13. `payload.revision` is present exactly when `native_id` is
    `artifact@<token>`, `token` is non-empty, and `payload.revision.token`
    equals it.
14. `payload.revision.edited_at`, where set, is not earlier than `time`.
15. `payload.part_of`, where set, is not the event's own `artifact`.
16. `payload.paths` holds at most 300 paths, each non-empty, not starting with
    `/` and with no control character, sorted in byte order without duplicates;
    `payload.paths_truncated` is set only alongside a non-empty `paths`.
17. `payload.touches` holds at most 16 entries, with valid source ids and
    non-empty project ids, and at most 300 paths across all entries.
18. A `containers` ACL entry has a non-empty list of at most 16 containers,
    valid source ids, non-empty container ids, no entry-level source, and a
    `native_id` matching its canonical list's SHA-256 key.

## Idempotency, edits and deletions

Three ids, doing three different jobs:

- **artifact** — the thing. Stable for its whole life, across every edit and its
  deletion. `acme/api#12`, a Discord message id, a Drive file id.
- **native_id** — one *observation* of the thing. Equal to the artifact id for an
  artifact that cannot change, and `<artifact>@<revision token>` for one that
  can.
- **id** — Hearsay's id, derived from the source and the native id.

**Re-emitting is free, and is the expected behaviour.** Ingest is idempotent on
the event id: an event whose id is already in L0 writes nothing, and one an
operator deleted stays deleted (see deletions below). A connector that
is unsure whether it already sent something re-sends it. That is what makes a
webhook overlapping a backfill safe, and it is why a connector is not required to
remember what it has emitted.

The rule that makes it work: **two emissions that could differ in `payload` or
in `acl` must have different native ids.** If a source can change an artifact —
its content or who may read it — the connector puts the source's own version
token in the native id.

**An edit is a new event**, never an overwrite: L0 is append-only. The new event
carries the same `payload.artifact`, a `native_id` of `<artifact>@<token>` and a
`payload.revision` naming the token and, where the source says, when the edit
happened. Every earlier revision stays in L0 — that is the provenance for
anything distilled from it — and the newest revision of an artifact is the
current one.

### Which revision is the current one

`time` is when the artifact happened at the source and does not move: a message
posted at 10:00 that is edited at noon, or has its permissions changed a month
later, still has `time` 10:00 on every revision. That is what makes `time` usable
for recency and for a thread's ordering — and it is why `time` is **not** what
orders revisions. Every revision of an artifact is tied on it by construction.

Revisions of one artifact are ordered by:

1. `payload.revision.edited_at`, latest first, where both have one.
2. Ingest order — the order L0 received them — otherwise.

A connector's part in that is one sentence: **put the source's time for *this
revision* in `payload.revision.edited_at`, and leave `time` alone.** An edit
timestamp, a Drive revision's `modifiedTime`, the time a permission change was
observed. Where the source gives none, omit it and ingest order decides, which is
correct because a re-emission is by definition later than what it revises.

`edited_at` is never earlier than `time` — a revision cannot precede the thing it
revises — and validation rejects an event where it is, because that is the
symptom of a connector putting the artifact's own time in the revision's field,
which is exactly the mistake that would order an edit before the original.

The revision token is whatever the source gives that changes when the
observation does: an edit timestamp, an ETag, a Drive revision id, a GitHub
`updated_at`. It is opaque to Hearsay. A connector whose source has no single
token for that — content in one version field, permissions in another — composes
one, `<content token>+<permission token>`, and puts it in `payload.revision`
verbatim. Where an artifact has no content token at all — something the source
treats as immutable — the token is the permission part alone.

### When only the access list changes

An artifact whose ACL changed and whose content did not is a **new revision**,
not an exception. Discord channel `C123` is public, so every message in it
carries `acl: [{public}]`; someone makes the channel private. Nothing about any
message changed, so no `edited_timestamp` changed, so re-emitting with the same
native ids would deduplicate to nothing and L0 would keep `public` on every one
of them forever — which is what design.md's "re-syncs on change" exists to
prevent.

So: the connector re-emits each affected artifact with a native id whose
revision token reflects the new permissions (`<message id>@perm:<version>`), the
same payload, the same `time` — the message was still posted when it was posted —
`payload.revision.edited_at` set to when the permission change happened where the
source says so, and the new `acl`. The newest revision of an artifact is the
current one by the order above, so the ACL re-syncs by the same rule edits do,
with no second mechanism and nothing rewritten in place.

An ACL re-sync is the case that makes the ordering rule load-bearing: the
original and the re-emission are tied on `time`, and resolving that tie towards
the original would keep `public` on a message in a channel that is now private.

The runtime preserves these obligations:

- **It is a bulk operation.** A container that changes visibility means
  re-emitting every artifact in it. That is what a re-sync is, and the runtime
  drives it the way it drives a backfill: a connector that implements
  `Resyncer` does bounded work per `Resync` call, and the runtime stores the
  cursor after each one, so a re-sync interrupted by a restart resumes.
  Re-emitting an artifact whose permissions have not changed is deduplicated
  away, so walking part of a container twice costs nothing.
- **What is owed is durable, and so is how it is found.** A push connector told
  that a container stopped being public records the re-sync through its sink
  (`ResyncRequester`) before it answers the delivery, so an answered delivery is
  never a lost one. A delivery that never reached a running process, or failed,
  is caught during admitted exposure discovery: the runtime asks the connector (`Public`) about every
  container L0 still serves as public and owes a re-sync for each the source
  says is not. A container re-synced since its newest public artifact arrived is
  not asked about, because what that walk could not reach a second walk would
  not reach either.
- **Security admission fences affected reads immediately.** L0 may retain an
  earlier ACL until admitted resync commits. `ResyncAdmission`, `AdmissionGuard`
  and `ReplayGuard` let the authorization participant invalidate affected reads
  and hold the fence through authoritative completion. A delayed resync never
  authorizes serving content with revoked permissions.

**A deletion at the source is a tombstone event**: a new event of kind
`tombstone` whose `payload.target` is the artifact id it retracts. It uses the
source's deletion time when available; Discord and Slack use the target message's
creation time when deletion notifications carry no timestamp, while Drive,
tracker and work retractions retain the current artifact's time. The connector does not re-emit the artifact and does not
delete anything. The tombstone is a fact about the source, and the forward
provenance walk that re-distills what depended on the artifact is Hearsay's.

A tombstone is **its own artifact**, not a revision of what it retracts:
`payload.artifact` is `<target>:tombstone` by convention, and validation rejects
a tombstone whose artifact is its target. That is what makes a deletion notice
delivered twice land on one id — a tombstone timed by when the delete arrived
would produce a second event on every redelivery.

That is deletion **at the source**. Deletion **from Hearsay** — a pasted secret,
a departed employee, a legal hold — is an operator action that redacts payloads
and walks provenance forward. A connector has nothing to do with it, except
that its replays of a redacted event are dropped: re-emitting an event an
operator deleted stores nothing, returns no error and is counted on the
deletion record, so a backfill or a redelivery neither restores the content nor
stalls the connector. A new revision of the artifact — a new event id — is
admitted, the same as after a tombstone, with one exception: the
[conversation source](#conversation-kern) is closed against a message once it is
deleted, so a message stays deleted. The L1
documents built from the deleted events are re-distilled or deleted, the
stances resting on them are superseded, and the text L2 read from the deleted
content is redacted once it is no longer current; a tombstone gets the same
rebuild without that redaction.
`hearsay delete list` and `hearsay delete show <id>` are the record of each
deletion and of what it rebuilt.

A tombstone carries the same ACL as the artifact it retracts, so that the
retraction is visible to exactly the people the artifact was.

L0 hides revisions ingested before a tombstone for their artifact. A later
eligible revision with the same stable artifact id becomes current; the older
revisions remain retracted history and the tombstone remains in the change
feed. Replaying an existing tombstone keeps its original event id and ingest
position, so it cannot hide that later revision. A later retraction requires a
new tombstone event id. Event ids still reject changed payloads on replay.

## The ingest allowlist

Default deny at L0 (design, access control, control point 1). What is not in L0
cannot leak, so this is the cheapest control point and the one that must not be
bypassable by a connector.

The allowlist is not a separate list: it is the `containers` of the configured
sources. An event is written only if its `source` is configured **and** its
`payload.container.native_id` is one of that source's containers. A source's
single container entry `*` widens it to every container the credentials can see,
which is a deliberate choice a person makes in config, per source — the fallback
for a source whose whole boundary is the source itself, such as an agent's own
session stream.

Enforcement is in the runtime, not the connector: every event goes through a gate
that checks the source, validates the event, checks the kind against what the
connector declared, and only then writes. A connector cannot opt out of it, and a
connector that emits from a container config does not name is not broken — the
event is dropped and counted, and ingest carries on. The three checks before it
are contract violations and are returned to the connector as errors.

Emitting for a source other than the one the connector was configured for is
always an error, never a drop.

Filesystem reconciliation can retract a document after its old folder leaves
the allowlist. The runtime gate offers `RetractionSink.Retract` for a validated
`tombstone` in this case; ordinary `Emit` keeps the allowlist check. The
poller obtains the prior artifact and ACL from the durable
`DocumentInventory.Documents(ctx, source)` read on its sink. This read returns
current documents regardless of the current folder allowlist, including
documents that must now be retracted. A sink without that read cannot safely
perform removal reconciliation.

## The Go interface

A connector is a Go module that exports a `Factory`. Whoever builds the binary
registers it; there is no global registry and no `init`-time registration, so
what a binary can ingest is readable from its wiring.

A connector whose `reaction` events can ratify or demote also exports a
`ReactionGestureConfig` function and registers it with
`Registry.RegisterReactionGestures` after its factory. This optional capability
has the shared shape:

```go
type ReactionGestures struct { Ratify, Demote string }
type ReactionGestureConfig func(SourceConfig) (ReactionGestures, error)
```

The function decodes that connector's source settings, applies its defaults and
rejects invalid identifiers. It needs no secrets or network connection. The
registry returns the configured identifiers for a source, or reports that its
type has no gesture capability. It reports read-only sources as ineligible even
if their type registered the capability. The assertion worker uses this lookup
for reaction and reaction-removal job dispatch and for matching the `emoji`
identifier in a reaction's L0 native payload. A connector that declares this
capability emits reaction artifacts ending in `:reaction:<user id>:<emoji>` and
removal tombstones targeting those artifacts; this lets the shared follower
distinguish reaction removals from other tombstones. The gesture applies to the
containing chat thread or burst document. A third chat source provides its
own decoder and registry entry; the worker has no source-specific cases.

### Durable asynchronous acceptance and replay

An asynchronous ingestion acknowledgement is a local durable commit. It does
not establish that L0 or its derived knowledge is current. Authentication,
source permission, body validation and the ingest allowlist precede that commit;
acceptance and authenticated receipt lookup perform no Postgres operations.
Every shipped source uses this contract. HTTP producers return queued receipts;
stream acknowledgements and runtime checkpoints follow durable acceptance.

The shipped runtime assigns work as follows:

| Source | Collection and local acceptance | Authoritative work admitted in a window |
|---|---|---|
| GitHub | Verify webhook signatures; normalize and queue allowlisted deliveries. REST backfill queues each event before its page cursor advances. Visibility deliveries record a local versioned resync obligation before answering. | Replay captured deliveries; discover exposed repositories; complete owed repository walks. |
| Slack | Authenticate Socket Mode and configured workspace/channels. Acknowledge event envelopes only after all emissions and resync requests are durable. History and reply-page positions follow acceptance. | Discover exposed channels and walk current L0 artifacts for ACL resync, including channels the bot cannot read anymore. |
| Discord | Authenticate Gateway and configured guild/channels. Advance the session sequence only after dispatch accepts all emissions. READY records local outage-recovery walks. REST history positions follow acceptance. | Discover exposed channels and perform durable resync walks. |
| Drive | Authenticate notification channel tokens; notifications request the next source pass and carry no file state. | PollFrom, initial/recovery reconciliation, history backfill and their authoritative artifact/retraction reads. Persist the separate live cursor after confirmed emissions. |
| Obsidian | Validate mounted root, folder selection and configured owner at construction. | Filesystem polling/backfill with authoritative document inventory, removals and changed permission versions. |
| Tracker | Authenticate source bearer token; validate strict fields, source projects and supplied ACLs; queue the original request. Sender backfill uses the same POST contract. | Resolve a comment's inherited ticket ACL and deletion target; apply revisions/tombstones in the receipt transaction. |
| Agent | Authenticate the real agent; check its container, on-behalf-of human and event fields; queue the original request. Sender backfill uses the same contract. | Replay the validated session event. |
| Work and owner Work | Authenticate poster; validate attribution, request kind, configured references and field presence; queue the original request. Sender backfill uses the same contract. | Resolve project/workstream ACLs, record references, deletions and access propagation across both sources; reconcile unfinished propagation. |
| Conversation | Authenticate allowed agent and configured human owner; queue the validated message. Sender history uses the same contract. | Serialize the artifact, choose its revision and enforce permanent deletion. |

Tracker, Agent and Work accept `Idempotency-Key` with the same source/caller
isolation as Conversation. Without a key each HTTP request has a fresh acceptance
identity; retries that need the same receipt must supply the original key and
bytes. GitHub uses `X-GitHub-Delivery`, with a normalized-payload hash when that
header is absent. Their 202 body is
`{"status":"queued","receipt":{"id":"<receipt>","sequence":1}}`, and
`Location` names `/hooks/<source>/receipts/<receipt>`. Bearer sources authenticate
receipt GETs with the posting credential. GitHub verifies the webhook HMAC over
the GET body, normally empty. Receipt bodies expose `receipt`, `status`, `code`
and `reference` only. Conversation retains its documented `event_id` spelling.
Invalid bodies, credentials and configured-source permissions are refused before
acceptance; capacity/storage refusal is 503. Database-dependent conflicts are
receipt outcomes, not immediate authoritative reads during the POST.

`LocalCursors` and `LocalResyncs` use the sole inbox owner's versioned state
boundary, including when it is a private client in another process. Neither
reads Postgres. A source has one runtime owner. A crash after event acceptance
and before saving its cursor replays the page using stable event identities.
Resync Save and Finish compare the generation read for the walk; a concurrent
request keeps the new walk owed from its beginning. A completed generation's
cursor or completion cannot overwrite a newer request.

Drive, Obsidian and Work declare `AuthoritativeSource`. Their collection and
backfill run through `Runtime.RunSources`, never an idle database poll. The
service exposes this participant through `Deps.RunSources`. After the captured
ingestion barrier, the coordinator explicitly admits that participant and must
require a nil result before downstream work. The participant makes one bounded
backfill call per source pass, uses the local cursors and performs authoritative
exposure discovery and resync. Its generated events go through
`ingress.AdmittedFactory`, which accepts locally and confirms shared receipt
replay before returning to the source. These are emissions of admitted source
work; unrelated incoming records above the captured cutoff remain queued. A
failed source pass blocks downstream admission and retains its unfinished state.

Visibility requests call `ResyncAdmission` before recording their local debt.
`AdmissionGuard` and `ReplayGuard` also cover event/request acceptance and replay.
Security participants use these hooks to invalidate or fence affected reads
immediately; queued freshness never authorizes serving revoked content. Explicit
chat commands use the synchronous command recorder and applier, without also
queueing their command event.

The shared interfaces in `internal/connector` are:

```go
type Acceptance interface {
    Accept(ctx context.Context, caller, identity string, payload []byte) (inbox.Receipt, error)
    Lookup(ctx context.Context, caller, receipt string) (inbox.Record, error)
}

type AcceptanceFactory func(source, kind string, validate func(string, []byte) error) Acceptance

type QueuedPusher interface {
    HandlerQueued(AcceptanceFactory) http.Handler
}

type QueuedControlPusher interface {
    HandlerQueuedSink(AcceptanceFactory, Sink) http.Handler
}

type AcceptedReplayer interface {
    ReplayAccepted(context.Context, Sink, string, []byte) (inbox.Outcome, error)
}

type AccessClaimer interface {
    AccessModel() AccessModel
    AcceptedAccess(caller string, raw []byte) ([]AccessClaim, error)
}
```

#### Access claims

A connector that accepts events between windows implements `AccessClaimer`. A
claim names the source, container and artifact of each event replay will write,
and the access list it will carry, either the list itself or the artifact whose
current list it inherits. A request that replays into something other than its
claim is a security bug: the runtime serves protected reads on the strength of
it. Claim nothing when the list cannot be known before replay, and never for a
tombstone, a deletion or a request owing a re-sync; those acceptances fence reads
until a window has verified them. Requests of kind `ingest.event` are claimed by
the runtime from the event itself.

`AccessModel.Placed` promises that an artifact id names one container for ever.
Without it the runtime compares artifacts one by one. `AccessModel.Domain` joins
sources whose artifacts share identity or inherit each other's lists. A claim
grants nothing; [the authorization contract](../internal/authorization/README.md#accept-events-that-change-no-access)
defines what it is compared with and lists what each shipped source claims.

`QueuedPusher` accompanies a source's `Pusher` interface. A durable runtime mounts
its queued handler at `/hooks/<source id>` and its receipt paths beneath it.
`QueuedControlPusher` also receives the local control gate for durable resync
requests before acknowledgement.
`internal/connector/ingress.Factory` binds an inbox backend and a database-free
admission guard to each source validator. A validator receives an authenticated
caller identity from trusted connector code and rejects unauthorized or invalid
payloads immediately. `ingress.Events` validates normalized events against the
source, declared kinds, allowlist and a supplied caller authorization function.
It refuses denied containers before durable acceptance. Source-specific
checkpoint state machines remain with their runtime.

Acceptance kinds use the `ingest.` prefix. The stored envelope binds the payload
to its source and authenticated caller; receipt and idempotency identity are
scoped to both and the payload kind. An uncertain transport result is retried
with the same identity and payload bytes. A changed payload under that identity
is refused. New logical deliveries use new identities, even when their content
matches an earlier revision. Source cursors advance only after every covered
record is durably accepted; `inbox.Backend.Accept` can commit records and local
checkpoint changes atomically. A queued result does not authorize a checkpoint
to skip work that failed acceptance.

Receipts distinguish `pending`, `retryable`, `committed` and `terminal`.
`committed` carries the eventual `stored` or `unchanged` result and event id;
`terminal` carries a permitted deterministic refusal such as `deleted` or a
fixed event identity's `rewrite`. Transient and unknown errors remain retryable.
HTTP lookup exposes safe receipt/outcome fields only, never the accepted record
payload. Unknown, expired and foreign receipts receive the same not-found
answer. Resolved receipts follow configured inbox outcome retention; unresolved
records never expire. Expiry is not evidence that ingestion succeeded, and an
expired acceptance identity cannot silently create another delivery.

The coordinator captures one durable sequence cutoff and calls
`ingress.Drainer.DrainThrough(ctx, cutoff, fence)`. One admitted drainer processes
captured ingestion in sequence order, stopping at the first unresolved record;
records above the cutoff await another window. Its result counts committed and
valid-terminal work in the pass and all unresolved captured ingestion. Downstream
admission requires both a nil error and `result.Complete()`, which requires a
verified barrier check. A default result, retryable status or failed page read
cannot open the barrier. Non-ingestion inbox kinds have separate participants.

`ingress.PostgresWriter` records a receipt ledger in the same transaction as L0
and any source-specific `queue.Enqueue` effects. Source replay handlers receive
that transaction; conversation uses its artifact serializer within it. The
local committed/terminal outcome is recorded only after confirmed Postgres
commit. Recovery after commit and before local acknowledgement reads the
ledger's original outcome and skips the mutation, preserving event identity,
revision history, tombstones and job effects. Unknown commit results stay
unresolved until that recovery determines the result. Admission and replay guard
hooks let security owners fence mutations through the relevant commits; ordinary
content queueing does not defer a visibility reduction's safety obligations.
Synchronous commands and explicit mutations retain their own synchronous rules.

```go
type Factory func(ctx context.Context, src SourceConfig) (Connector, error)

type Connector interface {
    Describe() Descriptor
    Health(ctx context.Context) Health
    Close(ctx context.Context) error
}
```

A `Connector` on its own cannot produce anything. Every connector implements at
least one of the three ingest modes, and the runtime refuses to start one that
implements none:

```go
// Push: the source calls us.
type Pusher interface {
    Connector
    Handler(sink Sink) http.Handler
}

// Poll: we call the source, on the source config's refresh cadence.
type Poller interface {
    Connector
    Poll(ctx context.Context, sink Sink) error
}

// Optional: a live change feed whose position must survive a restart.
type CursorPoller interface {
    Poller
    PollFrom(ctx context.Context, sink Sink, from Cursor) (Cursor, error)
}

// Optional sink read for a feed that reports deletion without old ACL data.
type ArtifactReader interface {
    CurrentArtifact(ctx context.Context, source, artifact string) (Event, bool, error)
    CurrentArtifacts(ctx context.Context, source string) ([]Event, error)
}

// Optional sink wake for a verified notification.
type PollRequester interface { RequestPoll() }

// Stream: we dial the source, which sends events on the connection.
type Streamer interface {
    Connector
    Stream(ctx context.Context, sink Sink) error
}

// Optional: history.
type Backfiller interface {
    Connector
    Backfill(ctx context.Context, sink Sink, from Cursor) (BackfillResult, error)
}

// Optional: a completed history walk invalidated by config changes.
type BackfillVersioner interface {
    Backfiller
    BackfillVersion() string
}

// Optional: containers that can stop being public.
type Resyncer interface {
    Connector
    Public(ctx context.Context, container string) (bool, error)
    Resync(ctx context.Context, sink Sink, container string, from Cursor) (BackfillResult, error)
}
```

Push where the source supports it, poll for bounded reads, and stream for a
client-dialed live connection. A connector may implement several modes, and a
live source still needs `Backfiller` to get its history.

- **`BackfillVersion`** identifies the configured input set for a completed
  backfill. The runtime stores its short, printable value with the done cursor
  and starts a new bounded walk on a later process start if it changes. A
  connector changing its input set while a walk is unfinished also checks the
  version in its own cursor before resuming.
- **`Poll`** is never called concurrently with itself, so a poller may keep its
  position in memory without locking. It returns when it has emitted what one
  pass found. An error is retried on the next tick with backoff.
- **`PollFrom`** takes a separate durable cursor when a connector implements
  `CursorPoller`; the runtime saves its successor only after the call succeeds.
  A failed call replays from the former cursor. Its `Poll` method is not called
  by that runtime. A verified push notification may request an early poll;
  ordinary cadence remains the fallback.
- **`Stream`** runs in a runtime-owned goroutine until its connection ends or
  its context is cancelled. The runtime retries an ended stream with the same
  capped backoff as a failed poll. The connector owns its socket, heartbeat,
  source session and replay sequence; it advances the sequence only after
  emitting the dispatch. Its `Close` stops and joins any goroutines it starts.
  An unspecified `refresh` starts retries at the runtime's minimum refresh
  (30 seconds), rather than a poller's five-minute default.
  A stream that receives a permanent source rejection returns
  `ErrStreamPermanent` and reports failed health; the runtime stops retrying
  it until the process is restarted after an operator fixes the source.
- **`Handler`** is mounted by the runtime under a path it owns — `/hooks/<source
  id>` in Hearsay's own runtime, which is the URL the source is configured to
  deliver to. The handler verifies the source's own signature over the request —
  the runtime cannot, the scheme is the source's — and a delivery it cannot
  verify is rejected with nothing emitted.
- **`Backfill`** does a bounded amount of work per call — a page, a day, whatever
  the source's API pages by — and returns `{Next, Done, Events}`. The runtime
  stores `Next` and hands it back, so a backfill interrupted by a restart
  resumes. The first call gets the zero cursor. A `Cursor` is an opaque string
  that must survive a restart, so it may not refer to anything held in memory,
  and it is *stored* as text: valid UTF-8, no NUL byte, at most 4096 bytes.
  Arbitrary bytes go in as base64 rather than as themselves.
- **`Resync`** re-emits one bounded piece of one container's artifacts under the
  ACL they have now, and means what `Backfill` means, for that container. The
  runtime keeps one record per container — owed or not, the cursor, a count of
  requests, when the last one finished — and a request that arrives during a
  walk starts it again. A connector asks for one by type-asserting its sink to
  `ResyncRequester` and calling `RequestResync(ctx, container)`, which returns
  once the record is written and fails when the runtime has nowhere to keep it.
  **`Public`** is a network call the runtime makes during admitted exposure discovery, never on the
  health path.
- **`Health`** returns `ok`, `degraded` or `failed` with a detail line and the
  time of the last event. It must not make a network call, and its detail carries
  no credentials, no event text and no personal data: health is served more
  widely than L0.
- **`Close`** is called once and returns when every goroutine the connector
  started has stopped. A connector owns no goroutine that outlives it.

`Descriptor` is `{Type, Kinds}`: the type the config selects it by, which must
match the type it was registered under, and every kind it can emit, including its
extension kinds. `Kinds` is enforced — emitting an undeclared kind is an error —
so that what a source can produce is readable from config rather than discovered
in production.

`Sink` is where events go:

```go
type Sink interface {
    Emit(ctx context.Context, ev Event) error
}
```

`Emit` is safe for concurrent use and safe to call with an event that was emitted
before.

### Chat commands

A connector whose source delivers chat slash commands to it — over its own
socket, or to its push handler — does not apply them, and never reads or
writes L2. It parses the source's request into a `Command` and hands it to the
runtime, which its sink implements as a `CommandSink`:

```go
// Optional sink capability: record, apply and return a chat command's result.
type CommandSink interface {
    Command(ctx context.Context, cmd Command) (CommandResult, error)
}

type Command struct {
    Event      Event  // the `command` event; its author is who ran it
    Verb       string // CommandPin ("pin") or CommandMerge ("merge")
    Target     string // pin: the artifact whose document is pinned, the thread it was run in
    From, Into string // merge: the topic ids
}
```

The connector declares `command` in its descriptor and gives the event an id
the source gives that command once, so a request delivered twice is one event.
The runtime checks it as it checks any event, and then:

- **records it** in L0 as a `command` event of the source, which the distiller
  never reads. A command in a container the allowlist does not admit is
  answered `not_read` and recorded nowhere.
- **applies it** through the applier the process wired in, which maps the
  author to a configured human, reads as that person, and writes a pin
  through the gesture ledger (keyed by the command event, so a retry records
  nothing) or a merge through the topic ledger. Both hold the scope's `assert`
  serial key and refuse a person the scope's `ratified_by.principals` does not
  name.
- **returns the result**, a `CommandResult`: an `Outcome` (`pinned`,
  `already_pinned` and `merged` applied the command; every other outcome says
  why nothing changed, `unmapped`, `not_allowed`, `no_such_topic` and so on)
  and the ids and names the answer needs. The connector phrases it in the
  source's terms and answers the person ephemerally. It is the only thing
  a connector posts to a source.

A `read_only: true` source gets `ErrReadOnly`: nothing is recorded or applied,
and the connector answers nothing. Any other error means the connector sent a
command the contract does not allow, and it answers nothing either. The command
is applied in the process that received it, while the request waits, and
nothing retries it: a process that dies mid-command leaves it unapplied, and
the person runs it again.

### The source config a connector consumes

One entry of the config repository's `sources/` directory, parsed. The on-disk
format is [the configuration schema](config.md#sources); this is what reaches the
connector:

| Field | Meaning |
|---|---|
| `ID` | The source id. Goes in every event. |
| `Type` | The connector type, which selects the factory. |
| `Containers` | The repositories, channels or folders this source may ingest, by native id. Default deny; `*` widens it. |
| `Refresh` | How often the runtime calls `Poll`, and the retry base for `Stream`. Ignored by a push-only connector; the runtime applies its own floor and jitter. A stream with none retries from the minimum refresh (30 seconds). |
| `ReadOnly` | Hearsay never writes to the source ([above](#what-a-connector-does-and-what-it-must-not)). A connector that would describe a comment as a `command` describes it as ordinary content instead, and declares no `command`; the runtime refuses a chat command from it with `ErrReadOnly`. |
| `Settings` | The connector's own configuration, as JSON. Decode it with `DecodeSettings`, which rejects unknown fields so that a typo in config fails at startup. |
| `Secrets` | Credentials, resolved by the runtime from the environment. They never live in the config repository, which is checked in: config names a secret, the runtime supplies its value. |

A factory validates its settings and returns an error rather than a connector
that will fail later. A source that cannot start is a startup failure, not a
health status.

### Testing a connector

`internal/connector` ships a `Fake` connector implementing all three modes and a
`Recorder` sink. A post to the fake's handler with the query parameter
`command` is a `Command`, handed to the runtime, and answered with its
`CommandResult` as JSON. A connector's own tests should drive it through a `Gate` built
from the same `SourceConfig` as the allowlist, because that is what runs in
production, and assert on what the recorder received.

## Connector examples

Each source maps to L0 as below. A new source needs its factory registered in
the binary, with any optional gesture capability; third-party event shapes must
follow the shared contract above.

### GitHub

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Issue | `issue` | `acme/api#12` | `acme/api#12@<updated_at>`, or `…@<updated_at>+parent:<parent artifact>` for a sub-issue | repository `acme/api` |
| Issue or PR comment | `message` | `acme/api#12:comment:998` | `…@<updated_at>` | repository |
| `/hearsay` command comment | `command` | `acme/api#12:comment:998` | `…@<updated_at>` | repository |
| Hearsay's reply to a command | `github.reply`, base `command` | `acme/api#12:comment:999` | `…@<updated_at>` | repository |
| Pull request | `pull_request` | `acme/api#31` | `…@<updated_at>`, or `…@<updated_at>+paths:<hash of its paths>` where it touches any | repository |
| Review | `review` | `acme/api#31:review:77` | `…@<hash of state and body>` | repository |
| Review comment | `review_comment` | `acme/api#31:comment:88` | `…@<updated_at>` | repository |
| Commit on the default branch | `commit` | `acme/api@<sha>` | same — a commit's content does not change | repository |

`parent` is the issue or pull request for a comment or review, and `thread` is
the same: GitHub conversations are two levels. Author is the GitHub node id with
the login as `handle`. ACL is `public` for a public repository and
`{group, native_id: "acme/api"}` for a private one, which is the collaborator set
resolved at read time rather than a frozen list. Webhooks are `Pusher` with
signature verification in the handler; backfill is `Backfiller` over the REST
list endpoints with the page cursor; `repository.privatized` is a
`RequestResync`, and the re-sync is `Resyncer` over the same walk for one
repository, with no start date. Deleting a comment sends
`issue_comment.deleted`, which is a `tombstone` with artifact
`acme/api#12:comment:998:tombstone` and `target` the comment's artifact id.

An issue or pull request comment whose first line starts with the word
`/hearsay` is a `command`, with the same artifact, parent and thread as any
comment. Its `native` is the command read from it —
`{"id": 998, "repository": "acme/api", "issue": 12, "command": "merge", "args": ["topic:…", "topic:…"]}` —
and `"edited": true` on a revision whose `updated_at` is after its
`created_at`, which Hearsay does not run. A comment carrying the invisible
line `<!-- hearsay:reply comment=<id> -->`, which every reply Hearsay posts to
a command ends with, is a `github.reply` naming that command in
`native.reply_to`, whatever its text says, so a reply's webhook echo is never
a command. Deleting either is the same tombstone as for any comment.

A sub-issue is `part_of` its parent issue, `acme/api#10` or an issue in another
repository, read from the `parent_issue_url` the REST lists and the webhooks
both carry. A `sub_issues` delivery (`parent_issue_added`, `parent_issue_removed`
and their `sub_issue_*` mirrors) emits the sub-issue again, with the parent it
was added to or with none; the delivery about a sub-issue in another repository
is left to that repository's. GitHub does not promise to move `updated_at` when
only the parent changes, so a sub-issue's content token names its parent as
well — `2026-09-09T12:00:00Z+parent:acme/api#10` — and moving it, or taking it
out, is a new revision rather than a native id that comes back with different
content.

A pull request carries the paths it touches in `paths`, read from its files list
(`GET /repos/{repo}/pulls/{n}/files`), which gives each file's name and, for a
rename, the name it had — and a patch, which the connector never decodes. A
`pull_request` delivery carries no file list, so every delivery reads it again:
a push to the branch (`synchronize`) moves `updated_at` and changes the paths
together. The read stops once it holds 300 paths, three pages at GitHub's
largest page size, and sets `paths_truncated` where GitHub had more. The files
list is read separately from the pull request, so its content token names the
paths as well: `2026-09-09T12:00:00Z+paths:` and the first 16 hex digits of the
SHA-256 of every path followed by a newline, then `truncated` where the list was
cut. A backfill and a delivery that read the same list emit the same event.

Every native id with an `@` carries `payload.revision.token` equal to the part
after it, so an issue at `acme/api#12@2026-09-09T12:00:00Z` has that timestamp as
its token. A repository going private is an ACL change with no content change,
and GitHub gives no version for visibility, so the connector composes the token
the way the general rule says: `<content token>+perm:private` where the artifact
has a content token, and `perm:private` alone where it does not. Commits are the
second case — a commit's content never changes — so `acme/api@<sha>` re-emits as
`acme/api@<sha>@perm:private`. Without that clause that row would re-emit with
its original native id, deduplicate to nothing, and keep `public` on every commit
in a repository that is no longer public.

A review is the first case, though GitHub gives it no version: its body can be
edited and it can be dismissed, and no field moves when either happens. Its
content token is therefore the first 16 hex digits of the SHA-256 of its
lower-case state, a newline, and its body,
so an edited or dismissed review is a new revision and a backfill that reads it
after the fact does not collide with what L0 already holds. The source gives no
time for the change, so the revision has no `edited_at` and ingest order decides.

Checks out. The one thing worth naming: an edit to an issue body arrives with the
same `updated_at` granularity as a label change, so a connector emitting on every
`issues` webhook produces revisions whose content is identical. That is
acceptable — a revision that changes nothing is a row in L0, and the distiller
regenerates from the latest — but a connector that wants to avoid it hashes the
content into the revision token instead of using `updated_at`.

### Discord

Discord registers `ReactionGestureConfig`; it reads `ratify_emoji` and
`demote_emoji` from Discord settings, defaulting to `✅` and `👎`.

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Message | `message` | `<message id>` | `<id>@perm:<hash>` or `<id>@<edited_timestamp>+perm:<hash>` when edited | channel `<channel id>` |
| Thread | `thread` | `thread:<thread id>` | `<artifact>@perm:<hash>` | channel `<parent channel id>` |
| Reaction | `reaction` | `<message id>:reaction:<user id>:<emoji>` | same | channel |
| Deleted message | `tombstone` | `<message id>:tombstone` | same, with `target` `<message id>` | channel |
| Deleted thread | `tombstone` | `thread:<thread id>:tombstone` | same, with `target` `thread:<thread id>` | parent channel |
| Removed reaction | `tombstone` | `<reaction artifact>:tombstone` | same, with `target` `<reaction artifact>` | channel |

Discord gives `edited_timestamp` as `null` until a message is edited. The
permission component is always present, including for a public channel with
no overwrites. It identifies the overwrite set, not a unique transition: returning
to exactly the same overwrites with unchanged message content reuses an earlier
native id. In a public→private→public cycle the restricted revision can remain
current; in a private→public→private cycle the public revision can remain current
even though the channel is private again. Re-sync re-emits the same deduplicated
id and cannot repair either cycle. Visibility also depends on the guild's
`@everyone` role permissions, which this token omits: changing those alone can
produce the same id with a different ACL, refused by L0 as `ErrRewrite`.
These implementation defects are reported separately; the example does not
guarantee that permission cycles restore the current ACL. The token is
the first 16 hex digits of SHA-256
of the parent channel's permission overwrites sorted by id and type, with an
empty list encoded as `[]`. Discord provides no permission-change timestamp,
so those revisions have no `edited_at`; an edited message keeps its source edit
timestamp in `edited_at`. Threads are their own channel
ids, so a message in a thread has `container` = the parent channel (what the
allowlist names) and `thread` = the thread's artifact id — the distinction the
contract draws between container and thread is load-bearing here. Reactions carry
their author and no text, which is why `reaction` requires neither. ACL for an
allowlisted private channel is `{group, native_id: <channel id>}`, so the member
set is resolved at read time.
The `thread:` artifact prefix is necessary because a public thread and the
message it was started from share the same Discord snowflake. The message keeps
the bare snowflake; both artifacts can then coexist in L0.
A message directly in a thread has `parent` set to the thread artifact. A
message replying to another message has that message as `parent`; both keep the
same `thread` inside a native thread. A reply in an ordinary channel has only
`parent` and joins that channel's fixed time window.
The reaction emoji component is the custom emoji snowflake when one exists,
otherwise the Unicode emoji URL-escaped so punctuation cannot change the id's
structure.

Discord is a `Streamer`: it dials the Gateway and resumes a session after an
interrupted connection. The runtime owns retry, while the connector owns
IDENTIFY, heartbeats, sequence and RESUME. A private thread uses its own group
id so its narrower membership is not widened to the parent channel. Gateway
delete and reaction dispatches omit an occurrence timestamp; their `time` uses
the target message snowflake's source creation time.

Discord is also a `Backfiller` and `Resyncer`. It walks parent messages and
active and archived threads through REST using a stored page cursor. A fresh
Gateway READY requests a durable walk for missed messages after an outage;
`CHANNEL_UPDATE` requests one when the channel's public visibility changes.
The runtime's admitted `Public` check catches a private change made while the
process was down. REST message lists expose only messages that still exist;
they expose edited current revisions but no historical edit versions or
deletion tombstones.

Discord has no version number for a channel's permissions, so a channel that
changes visibility is the composed-token case: the connector re-emits the
channel's messages with a token of `perm:<hash of the channel's permission
overwrites>`, or `<edited_timestamp>+perm:<hash>` for a message that had also
been edited. Because the member set is a `group` entry rather than a list of
people, this is only needed when the *shape* of access changes — public to
private — not when somebody joins or leaves the channel.

One gap found while writing this, and the reason a tombstone is its own artifact.
Discord's `MESSAGE_DELETE` carries no timestamp for the deletion, so the obvious
shape — a tombstone timed by when the gateway event arrived — produces a
different native id every time the gateway replays after a reconnect, and
reconnects replay. Hanging the tombstone off a fixed artifact id,
`<message id>:tombstone`, makes a replayed deletion idempotent like everything
else.

### Slack

Slack registers `ReactionGestureConfig`; it reads `ratify_emoji` and
`demote_emoji` from Slack settings, defaulting to `white_check_mark` and `-1`.

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Message or thread reply | `message` | `<channel id>/<ts>` | `<artifact>@<content hash>+perm:public` (or `perm:private` after re-sync) | channel `<channel id>` |
| Reaction | `reaction` | `<channel id>/<ts>:reaction:<user id>:<name>` | same, or `<artifact>@perm:private` when restricted | channel |
| Deleted message | `tombstone` | `<channel id>/<ts>:tombstone` | same, with `target` `<channel id>/<ts>` | channel |
| Removed reaction | `tombstone` | `<reaction artifact>:tombstone` | same, with `target` `<reaction artifact>` | channel |

A Slack `ts` is unique only within its channel, so the channel is part of every
artifact id. Slack is two-level: a thread reply's `thread` and `parent` are both
the message it answers (`thread_ts`), and the message itself carries neither.
There is no separate thread artifact. The distiller makes a message that replies
name as their `thread` the root of a `chat_thread` keyed by the message's
artifact, with bursts over the message and its replies, and the message stays in
its channel's 30-minute window as well. Discord replies outside a native thread
name their message only as `parent`, so they stay in the window.

Slack reports a message again whenever something about it changes that is not
its content: a thread root is re-sent with its reply count on every reply, and
an app can update a message without marking it edited. The content token is
therefore the first 16 hex digits of the SHA-256 of what the payload says — the
author, the text, the thread and the edit's `ts` — so an unchanged message
re-emits the same native id and a changed one is a new revision. An edit's
`edited.ts` is `payload.revision.edited_at`. The permission part is `perm:public` while a channel is public. A private
or archived channel is restricted to the source-native channel group, and its
message token changes to `perm:private`. The ACL is `public` or that group.

The author is the Slack user id (`U…`), of kind `user`, or `bot` for an app's
message: its bot user's id, or its `bot_id` (`B…`) where it has no bot user.
Slack's events carry no names, so there is no `handle` or `display_name`.
`<@U…>` in the text is a mention. `url` is the message's archive link,
`https://slack.com/archives/<channel>/p<ts without the dot>`, with
`?thread_ts=<root ts>&cid=<channel>` on a reply. A reaction's name is its Slack
shortcode (`+1`, `white_check_mark`, `thumbsup::skin-tone-2`), URL-escaped in the
artifact id and kept verbatim in `native.emoji`. Its `parent` is the message;
the shared gesture worker resolves the message's whole thread or burst before
applying a configured emoji's action.

Deletions carry no time, so a tombstone's `time` is the deleted message's `ts`
and its id is fixed: a redelivered deletion is the same event. A deleted
message that has replies stays in Slack as a placeholder, which Slack reports
as a change to subtype `tombstone`; that is a tombstone too. Join, leave, topic,
name and pin messages are channel housekeeping and are not ingested.

Slack is a `Streamer` over Socket Mode. The connector asks
`apps.connections.open` for a URL with the app-level token, reads each
configured channel with `conversations.info` and the bot token, and refuses a
direct-message or Slack Connect channel with `ErrStreamPermanent`. It
acknowledges an envelope only after its events are through the gate, so an
emit that fails leaves it for Slack to deliver again, and it opens a new
connection itself when Slack sends `disconnect` to refresh one. An event from
another workspace, from a channel whose `channel_type` is not `channel`, or
marked `is_ext_shared_channel` is acknowledged and dropped before the gate.
History backfill reads one cursor-paginated `conversations.history` or
`conversations.replies` page per call. The runtime persists the position,
including pending thread roots. A Slack 429 records `Retry-After` before the
runtime retries. Channel archive and visibility events request a durable
re-sync before their envelope is acknowledged; during admitted work the runtime also
checks previously public containers. Re-sync reads current L0 artifacts,
which remains possible when Slack no longer lets the bot read the channel,
and emits new revisions under the restricted group ACL.

The connector also declares `command`. A Socket Mode `slash_commands` envelope
for `/hearsay pin` or `/hearsay merge` is acknowledged before the runtime
records or applies it. The command event uses the trigger id for stable native
identity, the Slack user as author, and the channel as container. A pin names
the thread root through `thread_ts` where supplied or a message permalink
argument; a merge passes its two topic ids as plain text. The runtime applies
the request, and the connector sends the result or refusal through the
envelope's `response_url` with `response_type: ephemeral`. It uses no channel
posting API. A read-only source acknowledges the envelope without recording,
applying or answering it; reactions remain ordinary L0 observations.

### Google Drive

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Document | `document` | `<file id>` | backfill: `<file id>@<head revision id>`; live: `<file id>@<head revision id>+perm:<observation version>` | folder `<folder id>` |
| Meeting transcript | `transcript` | `<file id>` | backfill: `<file id>@<head revision id>`; live: `<file id>@<head revision id>+perm:<observation version>` | folder |
| Comment on a document (future work) | `message` | `<file id>:comment:<comment id>` | `…@<modified time>` | folder |

The initial Drive backfill implements bounded `Backfiller` calls. It walks
one page of one explicitly configured folder per call. The source `containers`
are direct parent folder IDs; there is no recursive expansion. Candidate
transcript folders are separately listed in
`settings.transcript_candidate_folder_ids` and must also be in `containers`.
The remaining folders contain general documents. Candidate files are emitted
only when a directly applied label has the exact published ID configured in
`settings.meeting_transcript_label_id`; the human title does not participate.
Missing, different, duplicate or unreadable label metadata skips the file
without document fallback. Transient API failures retry the page.

The head revision ID is the content token. Drive returns `headRevisionId` for
binary files; for native Google Docs the connector takes the last ID in the
revisions list, which requires writer or owner access. A document edited ten
times can therefore have ten L0 events with one artifact id. ACL comes from
the file's current permissions:
`domain` sharing maps to `public`, a group permission to `group`, a per-person
share to `identity`. A transcript's author is often the meeting bot rather than a
person, which is why `transcript` does not require one; attendees go in
`participants` with role `attendee`.

The backfill uses the content head revision ID exactly.
Ongoing sync consumes Drive's changes feed with a separate durable cursor.
Every change re-fetches the file, its direct labels and current permissions.
The live observation version hashes the normalized ACL, folder, metadata,
document kind, change observation token and, on re-entry, the latest retraction
event id. An unchanged observation emits nothing.
This lets sharing-only changes and a public → private → public cycle produce
distinct revisions. A new or expired change token triggers a full
reconciliation of configured folders against L0; the token captured before
that scan catches any concurrent changes afterward. An optional
`settings.notification_url` registers an expiring Drive change channel.
Verified notifications wake the poller; the configured refresh cadence polls
the same durable feed if notification delivery is unavailable or missed.

Files whose direct parent is not configured are ignored before reaching the
gate, which also enforces the source allowlist. Deletions, moves outside the
allowlist, and meeting-label removal emit a tombstone under the former folder
and ACL. Its native id includes the revision it retracts, making each cycle
distinct and its replay idempotent. Change notifications, polling and recovery
re-fetch the current file, so a stale removal notice cannot retract a file
that is now eligible. A move back or exact label reapplication creates a fresh
revision under the stable file id using current content and ACL. Until that
revision is observed, the file stays retracted; unreadable, absent or wrong
labels and out-of-folder files cannot restore it.

### Obsidian

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Markdown note | `document` | `<vault-relative path>.md` (unsafe bytes percent-escaped) | `<path>@<SHA-256 content hash>+<permission hash>` | containing vault-relative folder |

A connector may implement `BackfillVersioner` with a stable `BackfillVersion()`
for its configured input set. The runtime stores that value in the completed
cursor and starts a new bounded walk after restart when it changes. An
unfinished walk remains resumable by its own cursor.

One locally mounted vault is one source. The source's explicit `containers`
are allowed folders and include descendants; the gate uses a folder boundary
for this source. Backfill visits a bounded set of filesystem entries per call
and stores the directory stack and last visited names in its cursor, so a
restart needs no process-local state. Symlinks are skipped. Markdown is kept
as-is in `text`; parsed YAML frontmatter is in `native`. The configured owner
is the author and the sole identity ACL entry by default. `public: true` is an
explicit opt-in. The permission hash includes the ACL, owner and configured
permission version, so a changed ACL with unchanged content is a new revision.
A return to an earlier ACL requires a new configured permission version.
A changed owner, ACL, root, folder allowlist or template list starts a new
backfill on restart; this is configuration handling, not live polling.
Polling reconciles a safe vault walk with the current document inventory in
L0 on every refresh. The inventory includes previously ingested folders no
longer allowed by configuration, so a restart still retracts removed notes.
An unchanged modification time skips reading a file; a changed time triggers
a content hash check before a revision is emitted. Missing, renamed, excluded
or newly disallowed notes receive a tombstone using their previous ACL. A
rename creates a new path artifact. The gate admits these retraction events
even when the old folder has left the allowlist; they contain no note text.

### Agent sessions

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Session start | `agent_session` | `<session id>` | `<session id>@start` | stream `<agent id>` |
| Session end | `agent_session` | `<session id>` | `<session id>@end` | stream |
| Turn | `agent_turn` | `<session id>` | `<session id>@turn:<turn id>` | stream |
| Tool call | `tool_call` | `<session id>` | `<session id>@call:<call id>` | stream |
| Next action | `next_action` | `<session id>` | `<session id>@next:<next id>` | stream |

The `agent` connector (`internal/connector/agent`) is a `Pusher` that agents
post their own session events to, one event per `POST /hooks/<source id>`. It is
not a source that Hearsay reads. The source's own signature is the agent's API
bearer token, the one its principal names in `token_env`:
`Authorization: Bearer <agent token>`. The author is the agent that token
belongs to, `{source, kind: agent, native_id: <agent id>}`. A body whose optional
`agent` names a different agent is refused. `on_behalf_of` names the person the
session acts for. It must be a configured human principal, and it becomes a
participant with role `author`, as it is on the API's own `audit` and
`assertion` events.

The artifact is the session, and each event is one revision of it, keyed by
what the event is. An artifact's history in L0 is therefore the session in
order. `time` is when the session started (`started_at`) on every event,
because every revision of an artifact carries the same `time`. When the event
itself happened (`time` in the request) is `payload.revision.edited_at`, and it
orders the session's events. Posting an event again writes nothing. Posting the
same key with different content is answered 409 and writes nothing, because a
key names one thing that happened. Session, turn, call and next ids are 1 to 128 bytes
of letters, digits, `-`, `_`, `.` and `:`.

The container is the agent's session stream, `{kind: stream, native_id: <agent
id>}`. The source's `containers` are `*` or the agent ids allowed to post. An
agent that is not allowed is refused with 403, so the event is not dropped
without the agent knowing. The ACL is two `identity` entries in this source, the
agent and the person, whose native ids are their principal ids. Nobody else is
on it. A turn's `text` is `payload.text`. The session id, phase, turn, call or
next id, tool name, a tool call's `input` and `output`, and a next action's scope,
action and verdicts are in `payload.native`.
None of these kinds is distilled.
After using a bundle, the consumer posts a `next_action` with the bundle's
scope and an action of `asked`, `proceeded` or `asserted`. It may include
conflict verdicts, each with a distinct `topic_id` and `real` or `spurious`
verdict. `get_session` attributes the action to the latest bundle audit in
the same session and scope that precedes the action. Its
`bundle_audit_by_next_action` map names the audit event id for each attributed
next action event id. An action without an earlier bundle in that scope remains
in the trace without an attribution.

The responses are 202 with queued status and a receipt after durable local
acceptance, 400 for a request that is not a valid event, 401 for a missing
token or one that is not an agent's, 403 for a body naming another agent, a
person who is not a configured human, or an agent the source does not allow,
and 409 for an acceptance identity reused with different bytes. A rewritten
event key is a terminal receipt outcome. The requests of one session, one per kind:

```http
POST /hooks/agent-sessions
Authorization: Bearer <shed's token>
Content-Type: application/json

{"on_behalf_of": "kyle", "session": "s-01", "kind": "agent_session", "phase": "start",
 "started_at": "2026-09-23T17:00:00Z", "time": "2026-09-23T17:00:00Z"}
```

```json
{"on_behalf_of": "kyle", "session": "s-01", "kind": "agent_turn", "turn": "1",
 "started_at": "2026-09-23T17:00:00Z", "time": "2026-09-23T17:00:05Z",
 "text": "Reading the retry policy before changing it."}
```

```json
{"on_behalf_of": "kyle", "session": "s-01", "kind": "tool_call", "call": "c-1", "tool": "get_bundle",
 "started_at": "2026-09-23T17:00:00Z", "time": "2026-09-23T17:00:06Z",
 "input": {"scope": "api"}, "output": {"tokens": 1830}}
```

```json
{"on_behalf_of": "kyle", "session": "s-01", "kind": "next_action", "next": "1",
 "started_at": "2026-09-23T17:00:00Z", "time": "2026-09-23T17:00:09Z",
 "scope": "api", "action": "proceeded",
 "verdicts": [{"topic_id": "topic:retry-policy", "verdict": "real"}]}
```

```json
{"agent": "shed", "on_behalf_of": "kyle", "session": "s-01", "kind": "agent_session", "phase": "end",
 "started_at": "2026-09-23T17:00:00Z", "time": "2026-09-23T17:10:00Z"}
```

The turn above is written as:

```json
{
  "id": "evt:agent-sessions:s-01@turn:1",
  "source": "agent-sessions",
  "native_id": "s-01@turn:1",
  "kind": "agent_turn",
  "time": "2026-09-23T17:00:00Z",
  "payload": {
    "artifact": "s-01",
    "container": {"kind": "stream", "native_id": "shed"},
    "text": "Reading the retry policy before changing it.",
    "author": {"source": "agent-sessions", "kind": "agent", "native_id": "shed"},
    "participants": [{"identity": {"source": "agent-sessions", "kind": "user", "native_id": "kyle"}, "role": "author"}],
    "revision": {"token": "turn:1", "edited_at": "2026-09-23T17:00:05Z"},
    "native": {"session": "s-01", "turn": "1"}
  },
  "acl": [
    {"kind": "identity", "source": "agent-sessions", "native_id": "shed"},
    {"kind": "identity", "source": "agent-sessions", "native_id": "kyle"}
  ]
}
```

### Generic tracker

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Ticket | `issue` | `<project>#<ticket>` | `<artifact>@<content hash>` | project `<project>` |
| Comment | `message` | `<project>#<ticket>:comment:<comment id>` | `<artifact>@<content hash>` | project |
| Deleted ticket or comment | `tombstone` | `<artifact>:tombstone:<hash of the retracted native id>` | same, with `target` the artifact | project |

The `tracker` connector (`internal/connector/tracker`) is a `Pusher` for any
issue tracker with no connector of its own: Jira, Linear, an in-house one. A
small sender that the team runs reads its tracker and posts tickets and comments
in the shape below to `/hooks/<source id>`, one per POST. Hearsay never calls
the tracker. There is no vendor adapter and no pull API. A backfill is the
sender posting everything it holds again, which writes nothing that L0 already
has.

The sender authenticates with `Authorization: Bearer <token>`. The token is the
value of the environment variable that the source's `secrets.token` names.
The containers are project keys, and each one needs an access list in
`settings.access` ([config](config.md#generic-tracker-source)). Project keys,
ticket keys and comment ids are 1 to 128 bytes of letters, digits, `-`, `_`,
`.` and `/`. They cannot contain `#`, `:` or `@`, because those separate the
parts of an artifact id.

A ticket's artifact is `<project>#<ticket>`, the shape a scope's `tracker:`
mapping reads. So ticket `ENG-42` of project `ENG` in source `linear` is entity
`tracker:linear:ENG#ENG-42`, and its document is the one `l3` finds for that
entity. `parent` becomes `part_of` `<parent project>#<parent ticket>`. The
parent's project defaults to the ticket's own and may be another project. The
tracker's hierarchy therefore becomes entities through the scope mapping, the
same way GitHub sub-issues do. A comment's `parent` and `thread` are its
ticket. Tracker conversations have two levels, and the comment is part of the
ticket's `issue` document. `title` and `body` become `payload.title` and
`payload.text` (a comment's `body` is its text), and `url` becomes
`payload.url`. `author` is the identity hint in this source: `id` becomes
`native_id`, plus `handle`, `name` (as `display_name`) and `email`. Its `kind`
is `user` or `bot`. The project and ticket keys, `status` and the
`assignees` identities go in `payload.native`. `time` is `created_at` on every
revision, and `updated_at` is `payload.revision.edited_at`, which orders
revisions.

A ticket may also carry `state`: exactly one of `proposed`, `started`,
`blocked`, `completed` or `abandoned`, mapped explicitly by the sender. When
given, it becomes `payload.state.core`, and a non-empty `status` also becomes
`payload.state.native`, kept verbatim. An empty `status` omits that native
label. `status` remains a free string in `payload.native`; without `state`,
the ticket emits no `payload.state`, whatever its `status` or text says. An
unknown or empty `state`, or a `status` over 64 bytes when `state` is given,
is refused with 400 and writes nothing.

The revision token is the first 16 hex digits of the SHA-256 of everything the
event says: kind, times, payload and access list. The same revision posted
again, in any JSON layout, has the same event id and writes nothing. Any
change is a new revision, whether to the text, the status, the state, the
parent, the assignees, `updated_at` or the access list. A stale revision that
arrives late is stored but does not become current, because its older `updated_at` orders
it below the revision L0 already holds. A ticket that moves to another project
is a new artifact. The sender deletes the old one.

`deleted: true` is a deletion, and it reads only the ids. The connector reads
the artifact's current revision from L0 through its sink and emits a tombstone
with that revision's container, time and access list. The tombstone is named
after the revision, as Drive's are, so posting a deletion twice produces the
same tombstone. Deleting a ticket that came back after a deletion produces a
new tombstone. Deleting something Hearsay does not hold, or holds no longer,
emits nothing and resolves its receipt as unchanged. Deleting a ticket leaves its comments in L0.
They are no longer part of any document, because a document is built from its
root. A sender that wants them gone deletes them too.

Access fails closed. Each event carries its project's access list from
config, in the contract's own ACL shape. An entry with no `source` is in this
source. With `settings.ticket_acl: true`, a ticket may carry its own `acl`,
which replaces its project's list. The list is validated as config's is:
non-empty, and every `group` or `identity` names someone. A comment then
carries its ticket's current list, read from L0. A comment on a ticket Hearsay
does not hold resolves as a terminal refusal during replay, so under
`ticket_acl` a sender queues a ticket before its comments. Without `ticket_acl`, a ticket that carries an
`acl` is refused, and comments may arrive in any order. When a ticket's list
changes, its comments keep the list they were posted with until they are
posted again.

The responses are:

- 202 with queued status and a receipt after durable local acceptance.
- 400 for a request that is not a valid ticket or comment. The body says what
  is wrong.
- 401 for a missing or wrong token.
- 403 for a project that is not one of the source's containers.
- 405 for unsupported methods; authenticated GET retrieves a receipt.
- 409 for an acceptance identity reused with different request bytes.
- 413 for a body over 4 MiB.
- 503 for unavailable local acceptance; retry the same identity and bytes.

A comment on an unheld ticket under `ticket_acl` resolves as a terminal refusal.
Successful replay reports stored or unchanged through the receipt.

Unknown fields are refused, so a misspelt field is not dropped silently. A
field that does not apply to the request's `kind` is refused too. `state` is
ticket-only: a non-deletion comment carrying it is refused with 400 and writes
nothing, alongside `title`, `status`, `parent` and `assignees`. Deletions still
read only the ids.

A ticket, a comment on it, and the ticket's deletion:

```sh
curl -sS https://hearsay.example/hooks/linear \
  -H "Authorization: Bearer $HEARSAY_TRACKER_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @- <<'EOF'
{
  "kind": "ticket",
  "project": "ENG",
  "id": "ENG-42",
  "title": "Retry webhook deliveries with backoff",
  "body": "Failed deliveries are dropped today. Retry them with exponential backoff.",
  "status": "In Progress",
  "state": "started",
  "parent": {"id": "ENG-7"},
  "author": {"id": "u-17", "handle": "kyle", "name": "Kyle"},
  "assignees": [{"id": "u-23", "handle": "robin"}],
  "url": "https://tracker.example/ENG/42",
  "created_at": "2026-09-20T09:00:00Z",
  "updated_at": "2026-09-23T15:30:00Z"
}
EOF
# {"id":"evt:linear:ENG#ENG-42@b719e5454003f83a"}
```

```json
{
  "kind": "comment",
  "project": "ENG",
  "ticket": "ENG-42",
  "id": "9001",
  "body": "Cap the backoff at an hour and give up after a day.",
  "author": {"id": "u-23", "handle": "robin"},
  "url": "https://tracker.example/ENG/42#comment-9001",
  "created_at": "2026-09-23T16:00:00Z",
  "updated_at": "2026-09-23T16:00:00Z"
}
```

```json
{"kind": "ticket", "project": "ENG", "id": "ENG-42", "deleted": true}
```

A comment is deleted the same way, with `"kind": "comment"` and its `ticket`.
A ticket in a source with `ticket_acl: true` may add
`"acl": [{"kind": "group", "native_id": "security"}]`. The ticket above is
written as:

```json
{
  "id": "evt:linear:ENG#ENG-42@b719e5454003f83a",
  "source": "linear",
  "native_id": "ENG#ENG-42@b719e5454003f83a",
  "kind": "issue",
  "time": "2026-09-20T09:00:00Z",
  "payload": {
    "artifact": "ENG#ENG-42",
    "container": {"kind": "project", "native_id": "ENG", "name": "ENG"},
    "url": "https://tracker.example/ENG/42",
    "title": "Retry webhook deliveries with backoff",
    "text": "Failed deliveries are dropped today. Retry them with exponential backoff.",
    "author": {"source": "linear", "kind": "user", "native_id": "u-17", "handle": "kyle", "display_name": "Kyle"},
    "part_of": "ENG#ENG-7",
    "state": {"core": "started", "native": "In Progress"},
    "revision": {"token": "b719e5454003f83a", "edited_at": "2026-09-23T15:30:00Z"},
    "native": {"project": "ENG", "id": "ENG-42", "status": "In Progress",
               "assignees": [{"source": "linear", "kind": "user", "native_id": "u-23", "handle": "robin"}]}
  },
  "acl": [{"kind": "public"}]
}
```

The sender belongs to the team and is outside Hearsay. It is a translation from
the tracker's objects to this shape, plus a loop. Here is a sketch in Python
with only the standard library, for a tracker whose webhook sends
`{"event": ..., "issue": {...}}`:

```python
import json, os, urllib.error, urllib.request

HOOK = "https://hearsay.example/hooks/linear"
TOKEN = os.environ["HEARSAY_TRACKER_TOKEN"]

def person(u):
    return {"id": u["accountId"], "handle": u.get("username"), "name": u.get("displayName")}

def ticket(issue, deleted=False):
    project, key = issue["project"]["key"], issue["key"]
    if deleted:
        return {"kind": "ticket", "project": project, "id": key, "deleted": True}
    body = {
        "kind": "ticket", "project": project, "id": key,
        "title": issue["summary"], "body": issue.get("description") or "",
        "status": issue["status"]["name"],
        "author": person(issue["reporter"]),
        "assignees": [person(a) for a in issue.get("assignees", [])],
        "url": issue["url"],
        "created_at": issue["created"], "updated_at": issue["updated"],
    }
    if issue.get("parent"):
        body["parent"] = {"project": issue["parent"]["project"]["key"], "id": issue["parent"]["key"]}
    return body

def comment(issue, c, deleted=False):
    body = {"kind": "comment", "project": issue["project"]["key"], "ticket": issue["key"], "id": str(c["id"])}
    if deleted:
        return body | {"deleted": True}
    return body | {"body": c["body"], "author": person(c["author"]), "url": c["url"],
                   "created_at": c["created"], "updated_at": c["updated"]}

def post(body):
    req = urllib.request.Request(HOOK, data=json.dumps(body).encode(), method="POST", headers={
        "Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        if e.code >= 500:
            raise          # Hearsay could not store it: retry later
        print(e.code, e.read().decode())  # 4xx: the request is wrong, and a retry will not fix it
        return e.code

# Live: for each webhook the tracker sends.
def on_webhook(event):
    issue = event["issue"]
    if event["event"] == "issue_deleted":
        post(ticket(issue, deleted=True))
    else:
        post(ticket(issue))
        for c in issue.get("comments", []):
            post(comment(issue, c))

# Backfill: post everything again. Anything L0 already holds writes nothing.
def backfill(issues):
    for issue in issues:
        on_webhook({"event": "issue_updated", "issue": issue})
```

Times are RFC 3339. A `null` is read as an absent field.

### Work updates

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Project | `issue` | `<project>` | `<artifact>@<revision>` | `{kind: project, native_id: <project>}` |
| Workstream | `issue` | `<project>#<workstream>` | `<artifact>@<revision>` | project |
| Update on a workstream | `message` | `<project>#<workstream>:update:<update>` | `<artifact>@<revision>` | project |
| Update on a project | `message` | `<project>:update:<update>` | `<artifact>@<revision>` | project |
| Deletion | `tombstone` | `<artifact>:tombstone:<hash of the retracted native id>` | same | current revision's project |

The `work` connector (`internal/connector/work`) accepts factory and agent
updates at `POST /hooks/<source id>`. Each request is one JSON object, at most
4 MiB, authenticated with `Authorization: Bearer <poster's API token>`.
Unknown fields, including inside `repos` and `touches`, are refused. The source
configures posters and trusted attributors, with no class restriction and no
source secrets ([configuration](config.md#work-updates-source)).

Project, workstream and update ids are 1–128 bytes of letters, digits, `-`,
`_`, `.` and `/`. They exclude `#`, `:` and `@`, which separate artifact parts.
A project and a workstream require `name`; an update requires `text`.
`description` belongs to projects and workstreams. Their `name` and
`description` map to `payload.title` and `payload.text`; an update's `text`
maps to `payload.text`. `url` maps to `payload.url`. A workstream's `part_of`
is its project. An update's `parent` and `thread` are its workstream, or its
project if no workstream is given. The ids, native `status`, and authenticated
poster's principal id are retained in `payload.native`.

Only projects and workstreams may carry `state` and `status`. `state` is one
of `proposed`, `started`, `blocked`, `completed` or `abandoned`, and becomes
`payload.state.core`. An optional `status`, at most 64 bytes, becomes
`payload.state.native` when non-empty. A `status` without `state` is refused.
An update carrying either field, including `status` alone, is answered 400
with a reason saying the fields are not allowed on an update. Messages and
tombstones never carry `payload.state`.

`repos` belongs only on projects; `touches` only on workstreams. Both have at
most 16 entries, each naming a configured source id and a repository's
`project` container. The repository need not yet have been ingested. A
workstream has at most 300 paths across all entries. Projects emit
`payload.touches` from their repos, with no paths; workstreams emit it from
their touches. An update supplies neither field.

`created_at` is required RFC 3339 and supplies the event's `time` on every
revision. `updated_at`, also RFC 3339, defaults to `created_at` and cannot
precede it; it becomes `payload.revision.edited_at`. Like the tracker, the
revision is the first 16 hex digits of SHA-256 over kind, times, payload and
access list. An identical repost resolves to the same event id during replay
and writes nothing. A stale revision does not displace a newer current revision.

Without `author`, the author is the authenticated poster, an `agent` identity
in this source. Only a poster in `attributors` may give `author`, which must
name a configured human or agent principal. That principal becomes the
author (`user` for a human, `agent` for an agent), and the poster becomes a
participant with role `agent`.

A project with repos carries one canonical `containers` ACL entry over those
repositories. A project without repos carries identity entries for its poster
and author only. Children copy the project's current ACL through the sink's
`ArtifactReader`, reading only this source. Replay requires a child's project
to be held; an update on a workstream also requires that workstream. Senders
queue parents before their children.

Every non-deletion project post, including an identical repost, reconciles
all current children to the project's current list before its receipt commits.
Only children whose list differs are re-emitted. Their content and original
`time` stay the same. If an ACL revision would deduplicate to an older event,
its permission revision advances `edited_at` by one nanosecond above the
current child revision, so the new access list becomes current. Replay failures
leave the receipt unresolved. A retry or admitted reconciliation finishes the
walk by comparing current lists. Posts and reconciliation share a project lock. Run
one connectors process per source; several replicas would require a shared
lock.

A deletion carries only the artifact's ids and `deleted: true`. The shared
push tombstone reads the current revision and carries its container, time and
ACL, with `target` naming the retracted artifact. Deleting a project or
workstream leaves children in L0; delete each child separately to retract it.
A deletion of an artifact not held writes nothing and resolves as unchanged.

| Status | When |
|---|---|
| 202 with queued status and receipt | Request accepted durably; authoritative work awaits replay |
| 400 | Invalid request, with the reason in the body |
| 401 | Missing or unknown bearer token |
| 403 | Poster excluded by `posters`, untrusted attribution, or author not a configured human or agent |
| 405 | Unsupported method; authenticated GET retrieves a receipt |
| 409 | Acceptance identity reused for different request bytes |
| 413 | Body over 4 MiB |
| 503 | Local acceptance unavailable; retry the same identity and bytes |

Missing parents, conflicting record ids and rewritten revisions resolve as
terminal refusals during replay. Successful project replay confirms propagation
to its live children before its receipt commits. Transient ingestion or
propagation failures leave a retryable receipt.

A project, its workstream, an update on that workstream, and a project deletion:

```json
{
  "kind": "project",
  "project": "payments-rewrite",
  "name": "Payments rewrite",
  "description": "Move settlement off the legacy queue.",
  "state": "started",
  "status": "Building",
  "repos": [{"source": "github", "project": "acme/api"}],
  "url": "https://factory.example/p/payments-rewrite",
  "author": "kyle",
  "created_at": "2026-10-14T17:00:00Z",
  "updated_at": "2026-10-14T18:00:00Z"
}
```

```json
{
  "kind": "workstream",
  "project": "payments-rewrite",
  "workstream": "retry-policy",
  "name": "Retry policy",
  "description": "Bounded retries for settlement calls.",
  "state": "blocked",
  "status": "Waiting on review",
  "touches": [{"source": "github", "project": "acme/api", "paths": ["engine/server/retry.go"]}],
  "author": "shed",
  "created_at": "2026-10-14T17:05:00Z",
  "updated_at": "2026-10-14T18:10:00Z"
}
```

```json
{
  "kind": "update",
  "project": "payments-rewrite",
  "workstream": "retry-policy",
  "update": "u-17",
  "text": "Decided: cap retries at 5 with jittered backoff; the queue handles the rest.",
  "author": "kyle",
  "created_at": "2026-10-14T18:09:00Z"
}
```

```json
{"kind": "project", "project": "payments-rewrite", "deleted": true}
```

Post each object to `/hooks/projects` with the factory's token. For an update
on the project, omit `workstream`. The project above is written as:

```json
{
  "id": "evt:projects:payments-rewrite@6e0ada71977404da",
  "source": "projects",
  "native_id": "payments-rewrite@6e0ada71977404da",
  "kind": "issue",
  "time": "2026-10-14T17:00:00Z",
  "payload": {
    "artifact": "payments-rewrite",
    "container": {
      "kind": "project",
      "native_id": "payments-rewrite"
    },
    "url": "https://factory.example/p/payments-rewrite",
    "title": "Payments rewrite",
    "text": "Move settlement off the legacy queue.",
    "state": {
      "core": "started",
      "native": "Building"
    },
    "author": {
      "source": "projects",
      "kind": "user",
      "native_id": "kyle"
    },
    "participants": [
      {
        "identity": {
          "source": "projects",
          "kind": "agent",
          "native_id": "factory"
        },
        "role": "agent"
      }
    ],
    "touches": [
      {
        "source": "github",
        "project": "acme/api"
      }
    ],
    "revision": {
      "token": "6e0ada71977404da",
      "edited_at": "2026-10-14T18:00:00Z"
    },
    "native": {
      "project": "payments-rewrite",
      "status": "Building",
      "poster": "factory"
    }
  },
  "acl": [
    {
      "kind": "containers",
      "native_id": "08482eecc0225e0dfbedf470148f9ed70b93fa7d55e7ef34772ff3849ad8250a",
      "containers": [
        {
          "source": "github",
          "native_id": "acme/api"
        }
      ]
    }
  ]
}
```

### Documents and decisions on the work source

The `work` source also accepts two more request kinds, `document` and
`decision`, which record what was written and what was ruled about a project or
workstream it holds. The `project`, `workstream` and `update` requests are
validated and identified as described above.

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| Document on a workstream | `document` | `<project>#<workstream>:document:<document>` | `<artifact>@<revision>` | `{kind: project, native_id: <project>}` |
| Document on a project | `document` | `<project>:document:<document>` | `<artifact>@<revision>` | project |
| Decision on a workstream | `work.decision` (base `document`) | `<project>#<workstream>:decision:<decision>` | `<artifact>@<revision>` | project |
| Decision on a project | `work.decision` (base `document`) | `<project>:decision:<decision>` | `<artifact>@<revision>` | project |
| Deletion | `tombstone` | as for the artifact, with `:tombstone:<hash>` | same | current revision's project |

The `document` and `decision` ids follow the same grammar as the other ids:
1–128 bytes of letters, digits, `-`, `_`, `.` and `/`. `workstream`, when given,
names a held workstream of the project; a record without one is at project
level.

**A document** requires `name` and a markdown `body`, and takes an optional
`url`, which must be an absolute `http` or `https` URL. `name`, `body` and `url`
map to `payload.title`, `payload.text` and `payload.url`. The ids, the poster
and the work source the record is about are kept in `payload.native`
(`project`, `workstream`, `document`, `poster`, `work_source`). Reposting
revises it; `deleted: true` retracts it.

**A decision** carries:

| Field | |
|---|---|
| `context` | Optional prose: the situation. |
| `outcome` | Required: what was decided. |
| `rationale` | Optional prose: why. |
| `rejected_options` | Optional list of non-empty strings, at most 32. |
| `decider` | Required: `owner`, `chief_of_staff` or `committee`. |
| `supersedes` | Optional id of an earlier decision of the same project. |
| `spec_document` | Optional id of a document of the same project. |
| `pull_request` | Optional absolute `http` or `https` URL. |
| `question` | Optional question id: 1–256 bytes, no whitespace. |

Both kinds take `author`, `created_at` and `updated_at` exactly as the other
kinds do, including that only an attributor may give `author`.

L0 mapping of a decision. A decision is an extension kind, `work.decision`,
with `payload.base_kind` `document`, so that anything that knows only core
kinds reads it as a document, while a layer that gives decisions their own
handling can tell them apart. That is the smaller change than a new core kind,
which every layer's kind table would have to learn at once. `payload.title` is
the first line of `outcome` and `payload.text` is a readable rendering of the
fields, for search. The structured fields are kept, unrendered, in
`payload.native`, where later layers read them without parsing the text:
`decision`, `context`, `outcome`, `rationale`, `rejected_options`, `decider`,
`supersedes`, `spec_document`, `pull_request` and `question`, beside `project`,
`workstream`, `poster` and `work_source`. `pull_request` is also in
`payload.links`. Where a `supersedes` or `spec_document` resolved when the
record was posted, `native.supersedes_at` and `native.spec_document_at` record
the `source` and `artifact` it resolved to. That is evidence of posting time
only: a deleted record's id can be held elsewhere later, so reads resolve the
id again.

Both kinds copy their project's current access list, as workstreams and updates
do, and follow it when the project's `repos` change.

**Ids are project-wide.** A decision id, and likewise a document id, names at
most one held record in its project, across the work source, its owner source
(below) and the project and all its workstreams. Reposting the same artifact is
a revision, not a second record. A post that would hold the id a second time,
whether on the other source, under another workstream or at project level
against a workstream, is answered 409, writes nothing, and says in the body
where the id is held, which tells it apart from the missing-parent 409. Deleting
a record frees its id. `supersedes` and `spec_document` are therefore resolved
by (project, id) to exactly one record, whichever source or workstream holds it.
`work.Resolve`, over the records `work.Collect` reads from the pair's sources,
is the one resolution, and everything that follows either link, here or on a
read, uses it.

**Supersession.** `supersedes` must name a decision held in the same project,
on either source and under any workstream, or the post is answered 409. A
decision cannot supersede itself (400), and a post or revision that would close
a cycle, found by walking `supersedes` through the latest revisions of held
decisions (`work.ClosesCycle`), is answered 409. A revision is judged by its new
`supersedes`. A decision may be revised to name a different predecessor or none.
A `spec_document` that is not held yet is accepted, since documents can arrive
later; it resolves when it is.

**What reads serve.** A document is distilled like any markdown document, into
sections of class `spec` about the work source's `work:<work source>:<project>`
entity, and its workstream's when it has one: for the owner source's records as
well, so no entity is named after the owner source. A decision is distilled with
no model call into one L1 document of class `decision`, built from its
`payload.native`, whose `body.decision` holds the structured fields, and it is
placed as one topic, with one stance whose position is the outcome, about the
entity it belongs to. A revision replaces that stance and a deletion withdraws
it. The decision log of an entity is served by `get_bundle` and `traverse` with
each decision's id, decider and status: a decision is *superseded* exactly when
another held decision of the project names it in its latest revision's
`supersedes`, whichever source or workstream that decision is on, and *current*
otherwise. Nothing about the status is stored: it is read from the decisions
held now, so it follows revisions and deletions and does not depend on the order
the records were posted or processed in
([configuration](config.md#authority-by-source)).

**Posting under one lock.** The checks above and the write happen under a lock
keyed by work source and project, which a work source and its owner source
share, so two concurrent posts of one new id to the two sources leave exactly
one held. This needs both sources in one connectors process.

**The owner source.** A second `work` source whose `owner_of` setting names
the first is its *owner source*. It holds only documents and decisions: it
answers 400 to `project`, `workstream` and `update` (and their deletions).
A document or decision whose project, or workstream, the named work source does
not hold resolves as a terminal refusal during replay. Its records are in the project's container and carry the
project's access list. Replay of a project post that changes `repos` completes
propagation before its receipt commits; admitted reconciliation repairs
unfinished work. `payload.native.work_source` names the work source,
whichever of the two the record arrived on. The source a record arrives on is
its evidence's source, so a policy ranks or ratifies the owner source apart from
the work source ([configuration](config.md#authority-by-source)).
The ids of its records are as above, with the owner source's own id as the
event's source.

| Status | When |
|---|---|
| 202 with queued status and receipt | Request accepted durably; authoritative work awaits replay |
| 400 | Invalid request: missing `outcome`, a missing or unknown `decider`, an unknown field or one that does not belong to the kind, self-supersession, a project, workstream or update sent to an owner source |
| 401, 403, 405, 413 | As for the other kinds |
| 409 | Acceptance identity reused for different request bytes |
| 503 | Local acceptance unavailable; retry the same identity and request |

Missing parents/references, cycles and conflicting record ids resolve as terminal
refusals during replay. Propagation failures remain retryable receipt outcomes.

A document, and a decision that supersedes an earlier one and links the
document:

```json
{
  "kind": "document",
  "project": "payments-rewrite",
  "workstream": "retry-policy",
  "document": "spec-1",
  "name": "Retry policy spec",
  "body": "# Retry policy\n\nCap retries at 5 with jittered backoff.",
  "url": "https://factory.example/p/payments-rewrite/specs/spec-1",
  "author": "kyle",
  "created_at": "2026-10-14T18:20:00Z",
  "updated_at": "2026-10-14T18:30:00Z"
}
```

```json
{
  "kind": "decision",
  "project": "payments-rewrite",
  "workstream": "retry-policy",
  "decision": "d-2",
  "context": "Settlement calls fail transiently under load.",
  "outcome": "Cap retries at 5 with jittered backoff.",
  "rationale": "Five attempts cover the observed outage window.",
  "rejected_options": ["Unbounded retries", "A dead-letter queue first"],
  "decider": "owner",
  "supersedes": "d-1",
  "spec_document": "spec-1",
  "pull_request": "https://github.com/acme/api/pull/42",
  "question": "q-17",
  "author": "kyle",
  "created_at": "2026-10-14T18:40:00Z",
  "updated_at": "2026-10-14T18:50:00Z"
}
```

A deletion carries the ids and `deleted: true`:
`{"kind": "decision", "project": "payments-rewrite", "workstream": "retry-policy", "decision": "d-2", "deleted": true}`.
Post to `/hooks/<source id>` of the work source or of its owner source. The
decision is written to L0 as:

```json
{
  "id": "evt:owner-records:payments-rewrite#retry-policy:decision:d-2@f587029332260498",
  "source": "owner-records",
  "native_id": "payments-rewrite#retry-policy:decision:d-2@f587029332260498",
  "kind": "work.decision",
  "time": "2026-10-14T18:40:00Z",
  "payload": {
    "artifact": "payments-rewrite#retry-policy:decision:d-2",
    "base_kind": "document",
    "container": {"kind": "project", "native_id": "payments-rewrite"},
    "title": "Cap retries at 5 with jittered backoff.",
    "text": "Outcome: Cap retries at 5 with jittered backoff.\n\nDecider: owner\n\n…",
    "author": {"source": "owner-records", "kind": "user", "native_id": "kyle"},
    "participants": [{"identity": {"source": "owner-records", "kind": "agent", "native_id": "factory"}, "role": "agent"}],
    "links": ["https://github.com/acme/api/pull/42"],
    "revision": {"token": "f587029332260498", "edited_at": "2026-10-14T18:50:00Z"},
    "native": {
      "project": "payments-rewrite",
      "workstream": "retry-policy",
      "poster": "factory",
      "decision": "d-2",
      "work_source": "projects",
      "context": "Settlement calls fail transiently under load.",
      "outcome": "Cap retries at 5 with jittered backoff.",
      "rationale": "Five attempts cover the observed outage window.",
      "rejected_options": ["Unbounded retries", "A dead-letter queue first"],
      "decider": "owner",
      "supersedes": "d-1",
      "supersedes_at": {"source": "owner-records", "artifact": "payments-rewrite#retry-policy:decision:d-1"},
      "spec_document": "spec-1",
      "spec_document_at": {"source": "projects", "artifact": "payments-rewrite#retry-policy:document:spec-1"},
      "pull_request": "https://github.com/acme/api/pull/42",
      "question": "q-17"
    }
  },
  "acl": [
    {"kind": "identity", "source": "projects", "native_id": "factory"},
    {"kind": "identity", "source": "projects", "native_id": "kyle"}
  ]
}
```

### Conversation (Kern)

| Artifact | kind | artifact id | native_id | container |
|---|---|---|---|---|
| The owner's words | `conversation.message`, base `message` | `<conversation>/<exchange>:owner` | `<artifact>@<content hash>` | stream `<owner id>` |
| The agent's answer | `conversation.message`, base `message` | `<conversation>/<exchange>:assistant` | `<artifact>@<content hash>` | stream `<owner id>` |

The `conversation` connector (`internal/connector/conversation`) is a `Pusher`
for a person's conversation with their agent. The agent posts it, one message
per `POST /hooks/<source id>`; Hearsay never fetches anything for it. The
source's settings name exactly one owner, a configured human, and the agents
allowed to post ([config](config.md#conversation-source)). The agent
authenticates with its own API bearer token, the one its principal names in
`token_env`: `Authorization: Bearer <agent token>`.

An exchange is two messages, one request each. The owner's words are authored by
the owner, `{source, kind: user, native_id: <owner id>}`. The agent's answer is
authored by the agent whose token posted it, `{source, kind: agent, native_id:
<agent id>}`. Each is its own artifact, named by the conversation id, the
exchange id and the role, so deleting one exchange never touches another's text.
Both carry the conversation id as `payload.thread`, and `time` is when the words
were said (the request's `time`). Conversation and exchange ids are 1 to 128
bytes of letters, digits, `-`, `_` and `.`. They cannot contain `/`, `:` or `@`,
which separate the parts of an artifact id and its revision.

**Kind and routing.** The kind is the extension kind `conversation.message`,
with `base_kind` `message`. The container is the owner's stream, `{kind: stream,
native_id: <owner id>}`, never a `channel`, so neither the chat-thread nor the
chat-burst path distils these messages: both read messages from a channel. The
source's `containers` are the owner's id or `*`. The distiller recognises a
conversation's messages by the source's type and this kind, and gathers the
current messages that share a `thread`. That is the one marker the distiller
needs.

**Access.** Every event's ACL is one `identity` entry, the owner, in this source,
and nothing else. The posting agent is not on it: it reads the messages only as
an agent acting for the owner. The owner and each allowed agent list an identity
in this source whose `native_id` is their principal id, so that authorship
resolves and the owner can read what they said.

**Request.** One JSON object per request. Unknown fields are refused.

| Field | Type | |
|---|---|---|
| `owner` | string | required; the owner's principal id, which must be the source's |
| `conversation` | string | required; the event's `thread` |
| `exchange` | string | required |
| `role` | string | required; `owner` or `assistant` |
| `time` | RFC 3339 string | required; when the words were said |
| `text` | string | required, not blank |
| `interrupted` | bool | optional; only with `role: owner` |

An exchange that never completed is posted as the owner's words alone with
`interrupted: true`. The mark is stored as `payload.native.interrupted` and
absent otherwise.

**Revisions.** Each post is a revision of its artifact whose token is a hash of
the words, `time`, the mark, the author, the ACL and the revision it follows.
Replaying the artifact's current content again writes nothing and records the
current revision's id in its committed receipt. Changed text, or any other change to the content, is a
new revision that becomes the current one, and is never a conflict: voice mode
rewrites a rendering after the turn, and the last post is the one L0 serves.
Words that come back after another revision are a new revision, not the first
one over again. Agent session events are not distilled; rewriting their fixed
event identity resolves as a terminal rewrite refusal during replay.
Every write goes through one function in the connector, which is where a refusal
to take a message back belongs.

**Deleted messages stay deleted.** The owner of the source can delete messages
with the API's `delete` call (docs/design.md, [The `delete` call](design.md#the-delete-call)),
which redacts every revision of each message named and records one deletion. A
message so deleted is closed to the source: replay of a queued post, with the
same text or changed text, writes nothing and resolves its receipt as
`{"status": "terminal", "code": "deleted"}`. The artifact is the message, so only that message is
closed; the other role of the exchange and every other exchange are not. This is
the one place the contract departs from admitting a new revision after an
operator deletion, and it holds for replay that overlaps the deletion: the
source's sink serializes each artifact's write with its deletion, so the
deleted-check and the write are one step under one lock. A replay that gets the
artifact first is redacted by the deletion that follows it, and one that gets it
second finds it deleted, so once both have finished no readable revision of the
artifact exists. The check is on the artifact's deleted rows, which keep their
ids, times and kinds, so it holds however many revisions were posted. The agent
session source and every other source are not closed this way.

**Responses.** Valid posts return `202` only after the local durable inbox
commit, with `{"status":"queued","receipt":{"id":"<receipt>","sequence":1}}`
and a `Location: /hooks/<source id>/receipts/<receipt>` header. No Postgres
operation is performed on acceptance. The eventual event id depends on replay
order and is supplied by the receipt after the ingestion window.

An optional `Idempotency-Key` is 1 to 256 bytes without surrounding whitespace.
Retries after an uncertain response reuse the key and request. The same source,
agent and key with the same normalized request returns the same receipt;
different content is `409 identity_conflict`. Without a key each request is a
new delivery. Times are normalized to UTC microseconds before acceptance.

Each refusal has a JSON body `{"error":"...","code":"..."}` and accepts no
work.

| Status | Code | When |
|---|---|---|
| 400 | `invalid_request` | malformed body, unknown field, invalid or missing field, invalid idempotency key |
| 401 | `unauthorized` | no bearer token, or one that is not an agent's |
| 403 | `forbidden` | agent not allowed by the source, or another owner |
| 405 | `method_not_allowed` | method other than POST or receipt GET |
| 409 | `identity_conflict` | acceptance identity already holds different content |
| 410 | `expired` | acceptance identity has passed resolved-outcome retention |
| 413 | `too_large` | body exceeds the push limit |
| 503 | `internal` | durable storage is unavailable or refuses capacity |

`GET /hooks/<source id>/receipts/<receipt>` requires the same allowed agent's
bearer token. Another agent's or source's receipt is indistinguishable from an
unknown or expired receipt (`404 not_found`). Authentication and the source's
agent permission precede both request bodies and receipt lookup.

| Receipt status | Code | Meaning |
|---|---|---|
| `pending` | absent | durable acceptance awaiting replay |
| `retryable` | `replay_failed` | unresolved ingestion failure; the barrier stays closed |
| `committed` | `stored` | message or revision committed; `event_id` names it |
| `committed` | `unchanged` | current revision already says this; `event_id` names it |
| `terminal` | `deleted` | permanently closed message; no revision written |

Lookup returns `200` with `receipt`, `status`, optional `code` and optional
`event_id`; it performs no Postgres operation and includes no accepted text.
Pending and retryable receipts never expire; resolved receipts follow the
configured outcome retention. An expired receipt is not evidence of success.

The owner's words and the answer of one exchange:

```http
POST /hooks/kern
Authorization: Bearer <kern's token>
Content-Type: application/json

{"owner": "kyle", "conversation": "c-1", "exchange": "x-1", "role": "owner",
 "time": "2026-11-02T09:00:00Z", "text": "Let's use Postgres for the queue."}
```

```json
{"owner": "kyle", "conversation": "c-1", "exchange": "x-1", "role": "assistant",
 "time": "2026-11-02T09:00:07Z", "text": "Postgres it is. I'll note the decision."}
```

An interrupted exchange, the owner's words alone:

```json
{"owner": "kyle", "conversation": "c-1", "exchange": "x-2", "role": "owner", "interrupted": true,
 "time": "2026-11-02T09:05:00Z", "text": "And for the retry policy, I think we should"}
```

The first is answered `202 {"status":"queued","receipt":{"id":"<receipt>","sequence":1}}`.
After its ingestion window, receipt lookup reports `committed`, code `stored`,
and event id `evt:kern:c-1/x-1:owner@3f1c0a9d52b7e418`. The stored event is:

```json
{
  "id": "evt:kern:c-1/x-1:owner@3f1c0a9d52b7e418",
  "source": "kern",
  "native_id": "c-1/x-1:owner@3f1c0a9d52b7e418",
  "kind": "conversation.message",
  "time": "2026-11-02T09:00:00Z",
  "payload": {
    "artifact": "c-1/x-1:owner",
    "base_kind": "message",
    "container": {"kind": "stream", "native_id": "kyle"},
    "text": "Let's use Postgres for the queue.",
    "author": {"source": "kern", "kind": "user", "native_id": "kyle"},
    "thread": "c-1",
    "revision": {"token": "3f1c0a9d52b7e418"},
    "native": {"conversation": "c-1", "exchange": "x-1", "role": "owner"}
  },
  "acl": [
    {"kind": "identity", "source": "kern", "native_id": "kyle"}
  ]
}
```

The interrupted message's `native` is `{"conversation": "c-1", "exchange": "x-2",
"role": "owner", "interrupted": true}`. The answer is the same with artifact
`c-1/x-1:assistant`, `time` `2026-11-02T09:00:07Z`, the text of the answer and
author `{"source": "kern", "kind": "agent", "native_id": "kern"}`.

## Changing this contract

The L0 event shape is a contract other work depends on (CONTRIBUTING.md).
Changing it — a new required field, a kind removed, a different id format — is a
breaking change, called out in the pull request description, not a quiet edit
here. Adding an optional payload
field or a core kind is additive and needs only this document and the code
updated together, in the same commit.

## Security admission and completion

The shipped runtime applies trusted local authorization guards to shared source
acceptance, receipt replay and `Gate.RequestResync`. Authenticate, validate and
check allowlists before invoking them. An accepted change with unproven source
access fences serving before acknowledgement; tombstones and deletion requests
retain deletion fences for their cleanup lifecycle. An event that
[claims](#access-claims) access already verified for its container and artifact
changes none and is accepted without a fence. A pending deletion does not refuse
acceptance: the append applies nothing, and its replay waits for the admitted window
and obeys the source's deletion rules. GitHub privatization
establishes the container resync fence before its queued receipt. Stream resync
requests and admitted exposure reconciliation use that same gate.

Replay holds its mutation reservation through the actual Postgres transaction
and durable receipt outcome. A failed or uncertain attempt cannot establish
completion. Retrying the same receipt through the transactional replay writer
preserves its receipt-lock exclusion and immutable outcome. Retained pending
security records and owed resyncs are fenced before serving initialization.

A resync records source completion only after all emissions have confirmed commits
and its exact durable obligation is no longer owed. Resolved ingestion receipts
and settled resyncs retain their serving fences until authoritative reconciliation
proves safe ACLs for every affected derived serving path. Capture their exact
security tokens durably before that derived work. A callback return, completed
stage, content generation, timer or broadcast cannot clear a fence. The trusted safety and
completion interfaces are described in
[the authorization contract](../internal/authorization/README.md). Deletion
payload cleanup and source-specific tombstones retain their source rules.

Retained owner storage and private client connectivity are part of the deployment
contract. A source checkpoint and its accepted work must recover together; a blank
replacement inbox cannot establish acceptance or resync completion. Operators
must stop all participants before incompatible protocol replacement and preserve
pending receipts during drain/rollback. See [deployment and recovery](deploy.md#storage-and-recovery).
