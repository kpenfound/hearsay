# hearsay

Hearsay is an open-source context platform for teams using coding agents. The
decisions about a piece of work are scattered across chat threads, meetings,
issue comments and PR reviews, so handing that context to an agent means either
pointing it at one source or hand-writing a long prompt. Hearsay ingests team
communication and artifacts, distills them into layered knowledge that keeps its
provenance, and serves scoped, permission-filtered context bundles to agents and
humans through a small read and assert API. It is the thing an agent asks
instead: chat apps, CLIs and trackers become interfaces to it rather than the
place context lives.

Status: implemented end to end: nine source types, four services, MCP/HTTP
bundles and assertions, human corrections, evaluation, Compose and Helm.
Ownership views and a shipped embedding provider remain open. The distiller
and the assertion worker decide from Jev's typed judgments, and require it.

- [docs/design.md](docs/design.md) — what Hearsay is and how it works.
- [docs/connector-contract.md](docs/connector-contract.md) — the L0 event a
  source connector emits, and the interface it implements.
- [CONTRIBUTING.md](CONTRIBUTING.md) — how to build, test and run it.
- [docs/deploy.md](docs/deploy.md) — how to deploy it with Docker Compose or Helm.
- [docs/quiet-postgres.md](docs/quiet-postgres.md) — how to measure when it uses
  Postgres, and whether a Neon compute suspends in between.

## Architecture

A rough view of the design: sources feed four services that write and read four
layers in one Postgres. Generative model calls happen on the write path. Reads
are structured lookups; search can embed its query when an embedding adapter is
available. The shipped provider catalogue has no embedding adapter, so search
currently uses full text alone.
[docs/design.md](docs/design.md) has the full picture.

Accepted ingestion and required read audits first commit to a retained inbox owned
by connectors. One coordinator processes a fixed cutoff each UTC quarter-hour;
Postgres stays authoritative for knowledge. Bounded read/watch projections publish
with completed windows. Deployed clients use a private boundary and never open
the embedded store. See [deployment and recovery](docs/deploy.md) for retained
storage, freshness, maintenance and rollback requirements.

```mermaid
flowchart LR
    subgraph sources["Sources"]
        GH["GitHub"]
        Discord["Discord"]
        Slack["Slack"]
        Drive["Drive"]
        Obsidian["Obsidian"]
        Tracker["Generic tracker"]
        Sessions["Agent sessions"]
        Work["Work updates"]
        Conversation["Conversation"]
    end

    subgraph services["Four services, one binary"]
        C["Connectors<br/>push, poll or stream; write L0 only"]
        D["Distiller<br/>L0 to L1, cheap model"]
        A["Assertion worker<br/>L1 to L2, better model, serialized per scope"]
        API["API<br/>bundle assembly, MCP and HTTP, audit"]
    end

    subgraph pg["Postgres, with pgvector and full-text search"]
        L0[("L0 events<br/>what happened")]
        L1[("L1 documents<br/>what was said")]
        L2[("L2 graph<br/>what it means")]
        L3[("L3 views<br/>what is true right now")]
    end

    subgraph consumers["Consumers"]
        Agent["Coding agents"]
        Human["Humans, via chat apps and CLIs"]
    end

    GH & Discord & Slack & Drive & Obsidian & Tracker & Sessions & Work & Conversation --> C
    C --> L0
    L0 --> D --> L1
    L1 --> A --> L2
    L2 -. "rebuilt on demand" .-> L3
    L3 --> API
    L1 --> API
    API -- "audit and assert events" --> L0
    API <-- "get_bundle, resolve, search, assert" --> Agent & Human
```

GitHub, Discord and Slack (public channels) connectors ship, along with Drive
backfill and change sync, Obsidian vault backfill and polling, a generic tracker
source that accepts tickets and comments, an agent session source, and the `work`
source for factories and agents to post projects, workstreams and updates, and a
conversation source an agent posts a person's conversation to, one message at a time,
kept readable by that person alone. Slack
reactions and `/hearsay` commands support gestures in public channels.

## Quick start

For a new team setting up GitHub, Discord and Drive, start with the
[getting-started guide](docs/getting-started.md).

```sh
dagger check           # lint, tests and the image: every gate, in parallel
dagger api call hearsay dev -o ./dist/dev  # build the retained development bundle
dagger api call hearsay qa --script 'hearsay version'   # try a change in the shipped image
```

[Dagger](https://dagger.io) needs a container runtime; tests run only inside it.
[CONTRIBUTING.md](CONTRIBUTING.md#retained-development-stack) has development
initialization, credentials, startup and retained-storage commands.

To run it for a team, [docs/deploy.md](docs/deploy.md) deploys the published
image with [Docker Compose](docs/deploy.md#first-deployment): Postgres, the
migration job and the four services, from [deploy/compose/](deploy/compose/).
On Kubernetes, follow [Kubernetes with Helm](docs/deploy.md#kubernetes-with-helm);
the chart in
[deploy/helm/hearsay/](deploy/helm/hearsay/) deploys the same services, with the
migration as a hook Job, against a Postgres you provide.

The four services — connectors, distiller, assertion worker and API — are
subcommands of one binary. The API serves the context bundle and the handles a
consumer follows it with, over MCP and HTTP. `hearsay migrate` builds the
schema, `hearsay l0` reads what has been ingested, `hearsay distiller` turns those events into L1 documents, and
`hearsay assert-worker` turns the documents that decided, proposed or resolved
something into L2 topics and stances, and appends the stances agents write
through the API's `assert` call.
`hearsay connectors` hosts, polls and backfills the nine source types above as
the configuration specifies. A source of an unregistered type is a startup
failure. See [configuration](docs/config.md#sources) for each source's settings.

## License

[MIT](LICENSE).
