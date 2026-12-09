# Hearsay design

Hearsay is a memory service for one owner and the agents that work for them.
The agents record what they do; Hearsay keeps it, distills it, and hands it
back when an agent needs context.

## Scope

- **One owner.** Hearsay serves a single person's agents on that person's
  network. It has no notion of teams, of people with different rights, or of
  an agent acting for one person among several.
- **Agents are the only input.** Nothing pulls from Slack, GitHub or any
  other system. An agent that has access to such a system decides what is
  worth recording and posts it.
- **No synthesis at read time.** Reads are lookups. The one use of a model is
  to summarise a record when it arrives.
- **No inference.** Hearsay does not derive positions, detect disagreement or
  rank authority. A decision is in Hearsay because an agent posted it.

## Layers

| Layer | Holds | Changes |
| --- | --- | --- |
| L0 | Records, as agents posted them | Append-only. A new post of the same record is a new revision. |
| L1 | One document for each record's current revision | Rebuilt when the record is revised or distilled again. |
| L2 | Entities and the decision log | Follows the records that declare them. |

### L0: records

A record is posted to a source at `POST /hooks/<source>`. It is one of five
kinds:

| Kind | Is | Identified by |
| --- | --- | --- |
| `project` | Something being worked on | `project` |
| `workstream` | A piece of a project | `project`, `workstream` |
| `update` | A note on a project or workstream | `project`, optional `workstream`, `update` |
| `document` | A longer text, such as a spec | `project`, optional `workstream`, `document` |
| `decision` | Something decided | `project`, optional `workstream`, `decision` |

Posting a record with the same ids again revises it. Posting exactly what is
already held stores nothing. A post with `deleted: true` and the ids alone
removes the record from every read; its earlier revisions stay in L0.

Each kind takes only its own fields, and a record that breaks a rule is
refused whole with the reason. [`client.Record`](../client/record.go) is the
schema and its validation, shared by the service, the client and the test
stand-in.

Every L0 record keeps which agent posted it.

### L1: documents

Each record's current revision has one document, `l1:<source>:<artifact>`,
with a title, a summary, an outcome, open questions and the record's own
text.

- A `project`, `workstream` or `decision` is described from its own fields.
  No model is involved.
- An `update` or `document` is distilled by the model: one call that returns
  a summary, an outcome sentence and up to five open questions as JSON
  matching a fixed schema.

A document exists, and is searchable by its own words, as soon as its record
is stored. The summary arrives when the distiller reaches it. A record that
changes again within `quiet` of its last change waits, so a burst of edits is
distilled once.

Every distilled document records what produced it: the model the endpoint
named, the endpoint's host, a version of the prompt and schema, the context
length, how long the record was and how much of it was left out to fit, the
attempt that succeeded, token counts and duration. This is the material for
judging a model's output later, and `redistill` uses it to run again exactly
the documents one model or one prompt version produced.

An answer is refused, and the document tried again, when it is not JSON, does
not match the schema, was cut off at the output limit, is longer than the
record it summarises, or repeats itself. After `attempts` tries the distiller
gives up; the document keeps its text without a summary and `hearsay status`
lists it.

A record longer than the model's context is cut to fit, and the model is told
so. Hearsay cannot set the endpoint's context length: `context_tokens` must
match what the endpoint serves.

### L2: entities and decisions

A `project` record declares the entity `work:<source>:<project>`, and a
`workstream` record declares `work:<source>:<project>#<workstream>` under it.
Entity ids are how a read names what it is about.

A `decision` record enters the decision log with its outcome, who decided it
as the poster states, which agent posted it, and optionally the decision of
the same project it `supersedes` and a `question` key naming the question it
answers. A decision is current until another names it as superseded.
Supersession is read, not stored, so deleting the replacement restores the
original.

Hearsay refuses a decision whose id another decision of the project already
holds elsewhere, and one that would supersede itself through a chain. It does
not notice two decisions that disagree without naming each other.

## Reading

Every call is `POST /v1/<name>` with a JSON object, answered with JSON. A
scope is a source name, or the entity id of a project or workstream.

| Call | Returns |
| --- | --- |
| `get_bundle` | The context for a scope: its entities, the decisions that stand, the five most recent updates and documents, and open questions. Held to about 2,000 tokens by dropping from the bottom. A workstream's bundle includes its project's decisions, marked inherited. |
| `search` | Documents matching a full-text query, best first, optionally within a scope and a time window. |
| `decision_history` | Every decision linked to one decision by supersession or a shared question, oldest first, in full. |
| `get_l1` | One document with its text and what distilled it. |
| `get_l0` | One record as posted. |
| `list_sources`, `list_entities`, `list_documents`, `list_decisions` | What is held, for browsing. |
| `status`, `delete`, `redistill` | The owner's: the queue and its failures, removing an artifact, and distilling again. |

`GET /v1/calls` lists them. [`client`](../client) has a typed method for each.

## Access

A caller is known by its bearer token. The owner has one, and each agent has
its own; no agent holds the owner's.

An agent's configuration lists the sources it may read and the sources it may
post to. A read outside that list answers exactly as if nothing were there.
That boundary exists because an agent that handles untrusted text should not
be able to carry the owner's other material out with it; it is not a model of
people and permissions. There are no access lists on records and no roles.

The owner reads and posts everywhere, and can read as an agent would with the
`Hearsay-As` header, which is how `--as` works on the command line.

## Deletion

An agent deletes a record by posting its deletion. The record leaves every
read and its earlier revisions stay in L0.

The owner's `delete` is for text that must not be kept, such as a pasted
secret. It empties the body of every revision of one artifact and removes
everything derived from it. The ids, kinds and times of the revisions remain.

## Operation

Postgres holds every layer and the distillation queue. The API and the
distiller are separate processes that share nothing else. The schema is
applied by `hearsay migrate up` before either starts.

The API listens on a local address and, when `listen.tailnet` is set, as a
node of its own on the owner's tailnet, so agents on other machines reach it
by name without a proxy.

[Telemetry](telemetry.md) reports who called what, what was posted, and how
the distiller is doing. It never carries content.
