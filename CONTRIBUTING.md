# Contributing to Hearsay

Read [docs/design.md](docs/design.md) first. It is the source of truth for what
Hearsay is, and most disagreements about a change are settled by a paragraph in
it.

[AGENTS.md](AGENTS.md) holds the rules that bind every change, for an agent or
a returning contributor.

## Prerequisites

- Go, at the release `go.mod` declares. The floor tracks the current Go release
  rather than the oldest one that compiles, and it is raised deliberately, in
  its own commit.
  With the default `GOTOOLCHAIN=auto`, an older toolchain fetches the right one
  on the first build.

  `go.mod` is the only place a person writes that version: the Dagger module
  reads the `go` directive and runs every Go command in `golang:<that>`. It is
  not the only file that carries one, though — `dagger.lock` pins that image's
  digest. [Raising the Go floor](#raising-the-go-floor) has both.
- [Dagger](https://dagger.io) and a container runtime. Dagger is how everything
  runs: lint, tests, the binary, the image, migrations and the local stack.

  `dagger.toml` is the workspace: which modules are installed and how they are
  configured. Each module under `.dagger/modules/` pins the same engine version
  in its `dagger-module.toml`.
- [golangci-lint](https://golangci-lint.run) v2 for lint and formatting, if you
  want to run it outside Dagger. The lint check runs the version tagged in
  `hearsay:lint-base` (`.dagger/modules/hearsay/main.dang`); match it if a lint
  failure looks like a disagreement.

Tests run only inside Dagger, never directly on the host: they start processes
and need a migrated Postgres. `gofmt`, `go build` and `go vet` are fine on the
host.
- Postgres 16 with [pgvector](https://github.com/pgvector/pgvector) — only if
  you want a database Dagger did not start for you.

## Dagger

One tool for everything that runs code, so that CI and a laptop cannot disagree.
Dagger Cloud runs `dagger check` on every commit. The GitHub Actions
[release workflow](.github/workflows/publish.yml) only publishes on version tags;
it must not duplicate that commit gate with another copy of `dagger check`.

```sh
dagger check                   # every check below, in parallel; this is the gate
dagger check -l                # list them
dagger check --golangci-lint   # run one module's checks
dagger check --fail-fast        # stop at the first failure instead of seeing all of them
```

Two modules share the work, and the official golangci-lint module lints. The reusable Go module,
[`github.com/dagger/go`](https://github.com/dagger/go), finds every `go.mod`
in the workspace and owns the tests and the `go generate` drift check; it knows
nothing about Hearsay. The remote module is pinned at v0.4.0 through
`dagger.lock`; its source in `dagger.toml` has no version or branch. Refresh
the lockfile with `dagger lock update`. `hearsay`, in
`.dagger/modules/hearsay/main.dang`, is
ours and holds everything that module could not know: the formatter, tidy, compose and Helm checks, the binary, the image, migrations
and the dev stack.

| Check | From | Does |
|---|---|---|
| `go:test` | Go module | tests selected by `go-module`, `go-package` and `go-test`, run once per package, with `-tags=integration -race` against a migrated pgvector Postgres |
| `go:stale` | Go module | fails if a selected package's `go generate` would change a committed file |
| `golangci-lint:lint` | golangci-lint module | `golangci-lint run` with `.golangci.yml`: the `standard` linters (`govet` among them) and the enabled extras, in `hearsay:lint-base` |
| `hearsay:fmt-check` | hearsay | `golangci-lint fmt --diff`: the `gofmt` and `goimports` formatters `.golangci.yml` enables, which `run` does not apply |
| `hearsay:tidy-check` | hearsay | fails if `go mod tidy` would change `go.mod` or `go.sum` |
| `hearsay:compose-check` | hearsay | `docker compose config` on `deploy/compose` with `env.example` filled in, held to the shape in `docs/deploy.md`; `hearsay config validate` on its example configuration; `hearsay.service` held to its shape. No Docker daemon |
| `hearsay:dev-check` | hearsay | private owner startup ordering and cancellation; retained development initialization, credential preservation and unsafe-command refusal without a Docker daemon |
| `hearsay:helm-check` | hearsay | `helm lint --strict` and `helm template` on `deploy/helm/hearsay` with the values in `deploy/helm/ci`, held to the shape in `docs/deploy.md`; the refusals it must make; `hearsay config validate` on each config form as the kubelet mounts it. No cluster |
| `hearsay:control-credential-check` | hearsay | the control credential commands in `docs/deploy.md`, run as written with `kubectl` rendering the Secret; its exact bytes connect and start a client against the image's owner, and a newline-terminated credential is refused. No cluster |
| `dagger-dang-sdk:stale` | Dang SDK | fails if the SDK would regenerate anything under `.dagger` |
| `dagger-skill:stale` | Dagger skill | fails if the vendored Dagger skill under `.claude/skills/dagger` is out of date |

The Dang SDK and its helper are repository-local modules under
[`.dagger/vendor`](.dagger/vendor/README.md). That document records their
source commits, compiler compatibility edits and update procedure.

`dagger check -l` shows collection dimensions as `*`. Use
`dagger check -l --all --go` to expand the Go packages and tests, and
`dagger check --go` to execute their test and generate staleness checks.
For example, `dagger check --go --check=test --go-package=internal/config` runs
that package's tests. There are currently no Go generator directives; the staleness checks still
verify the selected packages without running generator commands.

The Go module keeps linting in separate modules. Hearsay installs the official
one, `dagger.io/go/golangci-lint`; it reads `.golangci.yml` and caches the Go
and lint caches between runs. Its `base` is `hearsay:lint-base`,
golangci-lint's own image, whose tag pins the version: the
release binary the module installs otherwise is built with a Go older than
`go.mod`'s and cannot type-check against its standard library.

`hearsay:go-test-base` is a Go image with a migrated Postgres bound as a
service (`hearsay:migrated-postgres`) and `HEARSAY_DATABASE_URL` pointing at
it, and the Go module's `base` setting in `dagger.toml` is wired to it. This
gives the Go module the release `go.mod` asks for and a database with the
current schema beside every test it runs. Its `goflags` setting,
`-tags=integration -race`, compiles in the tests that need Postgres and runs
everything under the race detector (the base carries gcc for its cgo), so
`dagger check --go` is the whole suite and each integration test has a DAG
link of its own. The default test and generate selections cover
the whole workspace. The other setting, `includeExtraFiles`, mounts
`docs/config.md`, `docs/connector-contract.md` and `cmd/hearsay/README.md`, which tests read and which live
outside `testdata/`; a test that opens another such file needs it added there.

Everything else is an ordinary function, addressed as `<module> <function>`:

```sh
dagger api call hearsay dev -o ./dist/dev    # retained Compose development bundle
dagger api call hearsay build -o ./hearsay  # the Linux binary
dagger api call hearsay image               # the container image hearsay ships in
dagger api call hearsay migrate --database-url=env://HEARSAY_DATABASE_URL
dagger api call hearsay playground          # a shell in the runtime, binary on PATH, Postgres beside it
dagger api call hearsay qa --script '...'   # the same, running a script; returns its output
dagger api call hearsay compose-smoke       # deploy/compose for real, in a Docker daemon of its own
dagger api call hearsay go-version          # what go.mod asks for; every Go container uses it
dagger api call hearsay go-test-base        # the container the Go module receives
dagger settings go                          # the Go module's settings and their values
dagger api functions                        # the modules; add a name for its functions
```

`build` and `image` take `--version` to stamp into the binary.

### Publishing a release image

Pushing a tag matching `v*` to this repository runs the
[Publish release image workflow](.github/workflows/publish.yml). It calls
`dagger api call hearsay publish` with the tag name as `--version`, publishing
one `linux/amd64` and `linux/arm64` manifest at
`ghcr.io/kpenfound/hearsay:<tag>`. It pushes no `latest` or additional tag.
Dagger Cloud still runs the checks on every commit; publishing does not repeat
that gate. Choose a release commit whose checks passed, then tag and push it.
For example, with a **new** version (the value below is only an example):

```sh
git tag v1.2.3
git push origin v1.2.3
```

The workflow uses its own `GITHUB_TOKEN`, with contents read and packages write
permissions; no repository secret is needed. It authenticates registry pulls
as well as publishing, so its smoke check works while the package is private.
The digest-qualified image address appears in the workflow run's log and
**Summary**, even if the subsequent smoke check fails. Use a successful run and
the [GHCR package versions](https://github.com/kpenfound/hearsay/pkgs/container/hearsay)
to find an image that actually exists and its digest to pin.

After the first publish, the owner must make the GHCR package public once for
operators to pull without credentials: open the `hearsay` package on GitHub,
then **Package settings → Danger Zone → Change visibility → Public** and
confirm the package name. Public repository visibility alone does not make a
new package public. GitHub documents
[package visibility](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility#configuring-visibility-of-packages-for-your-personal-account)
and [anonymous container pulls](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry).

The workflow pins Dagger to `v1.0.0-beta.25`; use that CLI version for the
manual commands below. The manual `publish` function remains available for
forks and other registries, separate from `dagger check`. Choose a valid OCI
tag for both the image tag and
`hearsay version`; `publish` does not add or remove a `v`. For GHCR, use a GitHub
personal access token (classic) with `write:packages` permission for the target
package, and a user who can publish to its owner. Put it in
`HEARSAY_REGISTRY_TOKEN` in your environment, never in the command line or
repository. For example, after checks pass:

```sh
dagger api call hearsay publish \
  --version=v1.2.3 \
  --image-address=ghcr.io/my-org/hearsay \
  --username="$GITHUB_USER" \
  --password=env://HEARSAY_REGISTRY_TOKEN
```

Omit `--image-address` to use `ghcr.io/kpenfound/hearsay`. For a fork or another
registry, pass an **untagged** address and credentials for that registry.
`publish` builds both platforms from `image` and returns one manifest's
digest-qualified address.

After a manual publish, smoke-check the registry image on both platforms with
Dagger, as the workflow does. If the package is private, log in to its registry
first (`docker login ghcr.io --username "$GITHUB_USER" --password-stdin`, with
the token supplied on standard input). Set `IMAGE` to the digest-qualified
address returned by `publish` and `VERSION` to the exact tag you published:

```sh
for platform in linux/amd64 linux/arm64; do
  actual_platform=$(dagger -c "container --platform=$platform | from $IMAGE | platform") || exit 1
  test "$actual_platform" = "$platform" || exit 1
  output=$(dagger -c "container --platform=$platform | from $IMAGE | with-exec -- hearsay version | stdout") || exit 1
  printf '%s: %s\n' "$platform" "$output"
  program=$(printf '%s\n' "$output" | awk '{print $1}')
  reported_version=$(printf '%s\n' "$output" | awk '{print $2}')
  test "$program" = hearsay && test "$reported_version" = "$VERSION" || exit 1
done
```

The platform calls must report `linux/amd64` and `linux/arm64`. Both version
calls must report exactly the chosen version in the binary's existing format,
`hearsay <tag> (commit ..., built ...)`; `v1.2.30` fails for tag `v1.2.3`.
A missing platform or a failed version check fails the workflow. No routine
check builds the release images: they are slow to build, and the release
workflow's smoke checks are where a broken platform or stamp shows.

### Trying a change

`playground` and `qa` run the change you have in the working tree, in
isolation. Both are the shipped image, rebuilt from the tree (a cached build
when nothing changed), with Postgres bound as a service, `HEARSAY_DATABASE_URL`
set, and `psql` installed and pointed at the database.

`playground` opens a shell in it:

```sh
dagger api call hearsay playground
```

`qa` is the same environment without a terminal: it writes `--script` to
`/test.sh`, runs it with `sh`, and returns the combined stdout and stderr with
the exit code on the last line. The exit code is reported, not raised, so a
failing plan still returns its transcript.

```sh
dagger api call hearsay qa --script '
hearsay version
psql -c "select 1"
hearsay migrate status
'
```

`qa` is the one to reach for from anything without a terminal — a coding
agent, a script, a CI step — and the one to prefer when the test plan is known
in advance, because the transcript is reviewable and the run is repeatable.
The same script produces a cached result until the tree changes.

### Retained development stack

Development needs Docker Engine with persistent daemon storage and Docker
Compose v2.24 or newer on the machine running the launcher. Dagger builds the
working-tree image; Compose runs Postgres, a separate migration job and the
four service subcommands. Its public ports are loopback 8080 and 8081. Keep
them free and run one development stack per Docker daemon.

Export a rebuildable bundle, then initialize a separate retained state directory
once:

```sh
dagger api call hearsay dev -o ./dist/dev
sh ./dist/dev/dev "$HOME/.local/share/hearsay-dev" init
```

Fill the empty required values in
`$HOME/.local/share/hearsay-dev/.env` as described in
[the deployment environment](docs/deploy.md#the-env-file).
Use distinct random tokens, a database password and matching database URL,
and real model credentials. Set up the configuration under that directory's
`config/` before first startup. The launcher pins `HEARSAY_IMAGE=hearsay:dev` and
`HEARSAY_DEPLOYMENT=dev`, including when the shell supplies other values.
It refuses to initialize an existing
directory, so rebuilding cannot overwrite its configuration or credentials.

```sh
sh ./dist/dev/dev "$HOME/.local/share/hearsay-dev" up
sh ./dist/dev/dev "$HOME/.local/share/hearsay-dev" status
sh ./dist/dev/dev "$HOME/.local/share/hearsay-dev" logs
```

`up` stops the four pipeline services, refreshes its Compose file from the bundle,
then imports the built image, runs migrations and recreates services. It keeps
`config/` and `.env` intact. Clients wait for an authenticated private status
response before launching their service subcommand. It returns after readiness succeeds;
the services stay running. Interrupting `logs` only stops log following.
Stop and remove containers with:

```sh
sh ./dist/dev/dev "$HOME/.local/share/hearsay-dev" down
```

Normal shutdown retains the Docker volumes `hearsay-dev_pgdata` and
`hearsay-dev-inbox`, and the state directory retains configuration and
credentials. Re-export `dev` and run `up` to rebuild and reattach the same
stores. The connectors container is their sole inbox writer/coordinator;
clients never mount its embedded store. Keep the same Docker context/daemon,
deployment identity, configuration and credentials across replacement. Losing
the daemon's storage loses these volumes, even if the bundle remains. A
disposable Docker-in-Docker daemon or a Dagger cache is not supported storage
for this development stack.

Configuration digest mismatches refuse reopening. Follow
[configuration changes](docs/deploy.md#changing-configuration) before changing
an established stack; a rebuild with unchanged configuration is supported.
Follow the deployment [rollout and drain procedures](docs/deploy.md#drain-and-rollback)
for pending work, schema and receipt compatibility when changing versions.

To deliberately discard **both** databases, including accepted pending work:

```sh
sh ./dist/dev/dev "$HOME/.local/share/hearsay-dev" reset --discard-all-data
```

Reset keeps the state directory and credentials for a fresh empty startup.
Back up both stores before a reset if they contain work you need. Normal
stop/rebuild never uses reset. The isolated `qa`, `playground`,
`postgres` and `compose-smoke` fixtures are disposable test environments;
they are separate from this retained development workflow.

To verify storage recovery on a daemon without development volumes, install
`jq`, export the bundle and run:

```sh
sh deploy/testdata/dev-recovery.sh ./dist/dev /tmp/hearsay-dev-recovery
```

The scenario starts the four services, writes a PostgreSQL marker, accepts an
event while PostgreSQL is stopped, kills the owner, removes the containers,
and recreates them using both retained volumes. It checks the original receipt
and sequence, the marker and refusal of a second owner. It uses placeholder
model credentials and an agent-session event that requires no model calls. It
stops workers before accepting work and never calls a model provider. On exit it removes containers and retains both volumes and the
state directory for inspection. Use the explicit reset command with that state
directory when the evidence is no longer needed.

`hearsay:migrated-postgres` runs `hearsay migrate up`, from the code under
test, in the Postgres image's init hook, before the server opens its TCP port,
so a test never connects to an empty database and a missing migration fails
the tests rather than being papered over by a fixture. That step is also what
proves the image is the pgvector build: migration 1 creates the `vector`
extension, which stock Postgres cannot. The tests carry the `integration`
build tag and read `HEARSAY_DATABASE_URL`; a check's output has a services
section showing Postgres starting alongside them.

The Go toolchain and the linter version come from the repository, not from
this document: `hearsay` reads the `go` directive out of `go.mod`, and the
linter image is a constant in its `main.dang`.

### The owner/work decision path, end to end

`TestWorkRecordsEndToEnd` (`cmd/hearsay/work_records_e2e_integration_test.go`)
is the proof that the `work` source's documents and decisions, authority by
source and access hold in a running Hearsay. It runs `hearsay all` (connectors,
distiller, assertion worker and API) against a database of its own, with the
owner/work pair and policy docs/config.md documents, posts a project and a
workstream, owner-source documents and rulings (authored by the owner through
the publisher agent) and work-source assumptions to `/hooks/<source>`, then
reads the project's and the workstream's `work:` entities as the owner through
`get_bundle` and `traverse`, and as another configured person, who gets what an
unknown scope gets. It asserts that the owner ruling is served `ratified`, the
chief assumption `superseded` by its successor, the successor and a relayed
owner ruling `inferred`, and the sealed spec a `spec` document. Every output is
in the test log, and `HEARSAY_E2E_EVIDENCE=<dir>` also writes the raw JSON.

The model provider is the one thing replaced: the `distill` and `assert` tiers'
`base_url` points at a local stub (no credential is reachable from a test), and
the test fails if a decision's text is ever sent to it. Decisions take no model
call. Rerun it with Docker alone, from the repository root:

```sh
deploy/smoke/work-records-e2e.sh [evidence-dir]
```

That starts the pgvector Postgres and runs the test in the Go image `go.mod`
asks for, so its output is **container evidence**: the test names the
environment it detected, and the script labels the run.
`dagger check --go --go-package=cmd/hearsay --go-test=TestWorkRecordsEndToEnd`
runs it alone, and `dagger check` runs it with every other test, so the gate
holds the path on every commit. It is not run through `qa`, whose image carries
the binary and no Go toolchain.

The separate services have theirs (`cmd/hearsay/services_*_integration_test.go`):
connectors, distiller, assertion worker and API as four processes over one
retained inbox, the private HTTP boundary and a Postgres proxy for each, so a test
can count a process's connections, cut it off or kill it. `--go-test` runs one by
name, as `--go-test=TestSeparateServicesLeavePostgresIdle`.
`TestCompareDatabaseAccess` is skipped in checks and runs through
`dagger api call hearsay compare`. [docs/quiet-postgres.md](docs/quiet-postgres.md)
records what the measuring ones showed.

The owner-decision call has its own: `TestDecideEndToEnd` runs `hearsay all`,
decides a stance as the owner over HTTP and over MCP with an agent carrying
the decision, and reads each result back through `stance_history`,
`get_bundle`, `traverse` and `hearsay gestures list`. Rerun it with Docker
alone through `deploy/smoke/decide-e2e.sh [evidence-dir]`, or alone in
Dagger with `--go-test=TestDecideEndToEnd`.

Kern's conversation as memory has its own: `TestConversationMemoryEndToEnd`
runs `hearsay all` on the conversation source docs/config.md documents, with a
second human, an agent that acts for them and a public ticket in the same scope
and topic. It posts a multi-topic conversation to `/hooks/<source id>` as the
agent allowed to post, polls `coverage` from `pending` to `covered`, finds the
conversation through `search` with `since` and `until` by a word only its
distilled summary holds, and reads the owner's stance through `get_bundle`,
`traverse` and `stance_history`. It reads the same scope as the second human
and as their agent (`search`, `get_l0`, `get_l1`, `get_bundle`, `traverse`,
`stance_history`, `coverage`, `watch`) and finds the ticket and none of the
conversation. It then `delete`s the decision's exchange, sees it `excluded` and
its words gone from every read once the distiller has rebuilt, and re-posts it
twice to see nothing written. The model provider and Jev are a local stub that
answers from what it is shown, so no real model is called. Rerun it with Docker
alone through `deploy/smoke/conversation-memory-e2e.sh [evidence-dir]`, or alone
in Dagger with `--go-test=TestConversationMemoryEndToEnd`.

### Changing the module

The modules under `.dagger/modules/` are written in
[Dang](https://github.com/dagger/dang-sdk). They have no generated code, so
editing `main.dang` is the whole change; `dagger api functions hearsay` shows
whether it still loads, and `dagger api call` runs one function. Type errors
surface when a function is first called, not when the module is listed.

The Go test base lives in `hearsay`, so the Go release and Postgres are written
down once.

`dagger.toml` pins the Dang SDK to v1.0.1; `dagger.lock` resolves it to
`6dde4a9ca2cb598bf281ba36778d2428ad53aa48`. The module scope declares
`engineVersion = "v1.0.0-beta.11"`; the release workflow uses CLI
`v1.0.0-beta.25`. These are separate pins, not comparable SDK and engine
release numbers. When updating either, check module loading, function execution
and `dagger-dang-sdk:stale`, rather than assuming a newer SDK is compatible.

The Go module's bare remote source is `github.com/dagger/go`. `dagger.lock`
pins it to `refs/tags/v0.4.0` at
`e327bee9103fe60cb66c9d11bf2e1604686021df` and records the container image
digests. It also retains v0.3.1 `gobuild`/`gomod` helper resolutions and older
image entries; those do not select the bare Go module's release. Its `main`
and `refs/heads/main` entries also point at `e327bee9`. Run `dagger lock update`
to refresh the recorded pins, then inspect the lockfile and run the checks. Call the Go
module's test and generate functions as well as listing them: listing alone
does not type-check the `hearsay:go-test-base` function they receive.

### Raising the Go floor

The floor tracks the current Go release rather than the oldest one that
compiles. Raise it in its own commit, doing nothing else, so a new toolchain's
stricter vet or lint lands somewhere it can be read:

1. Edit the `go` directive in `go.mod`. That is the only place a person writes
   the version: `hearsay` reads it for every Go container.
2. Resolve the new `golang:<the go directive>` and
   `golang:<the go directive>-trixie` images by executing the build and Go
   checks, then inspect the generated entries in `dagger.lock`. Updating
   existing pins alone does not prove the new images were resolved. Do not
   hand-prune or delete/regenerate the lockfile to remove retained entries.
3. Confirm it took — `rg 'golang:' dagger.lock` must include the new release's
   images. Inspect other entries against the modules that use them and report
   unexpected ones. The lock retains `golang:1.26-alpine` and the SDK's
   `golang:1.25-alpine` beside the current release's images.

Step 3 is not optional and no check does it for you. Passing checks alone does
not establish that the generated lock records every new image resolution.

## Running it

```sh
go run ./cmd/hearsay help              # every subcommand and what it does
go run ./cmd/hearsay version
go run ./cmd/hearsay config validate ./config
go run ./cmd/hearsay api               # one service
go run ./cmd/hearsay all               # all four in one process, dev only
go run ./cmd/hearsay connectors --source github
```

Logging is `--log-level` (debug, info, warn, error) and `--log-format` (json,
text, auto — auto means text when stderr is a terminal). Both also read
`HEARSAY_LOG_LEVEL` and `HEARSAY_LOG_FORMAT`; the flag wins. Logs go to stderr.

Every line carries the three fields the process attaches at start:
`service`, `version` and `instance`. `instance` is the hostname, which is the
replica identity in every container runtime; set `HEARSAY_INSTANCE` where
something knows better.

Fields are added as work descends, and `slog` appends rather than replaces, so
two writers reaching for one key put it on the line twice — `encoding/json`
keeps the last, and the field then answers two questions with one name. Two
facts are two fields: the connectors service says which connectors it hosts in
`hosting`, and the runtime says which source a line is about in `source`, the
standard field name for that.

Every service returns when the process is interrupted. That is not a
nicety — `hearsay all` composes all four, so a service that ignores cancellation
hangs local development, and each one's tests keep it honest.

The API is built. It needs Postgres — it reads every layer and writes an L0
`audit` event per bundle served — so `hearsay api` refuses without
`--database-url`. It serves `POST /v1/<call>`, MCP at `/mcp`, `/healthz` and
`/readyz` on `--listen` (`HEARSAY_API_LISTEN`, default `:8080`; `hearsay all`
takes `--api-listen`). The caller is named by `Hearsay-Principal` and must
present that person's bearer token. An agent named by `Hearsay-Agent` must also
present its own token. Configure each in `principals/`. To try it:

```sh
curl -s -X POST localhost:8080/v1/get_bundle -H 'Hearsay-Principal: kyle' \
  -H "Authorization: Bearer $HEARSAY_KYLE_TOKEN" \
  -d '{"scope":"tracker:github:acme/api#12"}'
```

The distiller is built. It needs Postgres, so `hearsay distiller` and
`hearsay all` refuse without `--database-url` (or `HEARSAY_DATABASE_URL`); with
no `--config` they start and distil nothing, because the configuration is what
names the model tier and the sources. Running it against a real provider needs
that provider's credential in the environment; no test ever does —
they replay recorded answers through the fake in `internal/llm`.

The connectors service is built too, and needs Postgres for the same reason: it
writes L0, and it keeps each source's backfill position there so that a restart
resumes rather than walking a source's history again. It serves the push
connectors' handlers under `/hooks/<source>` and its own `/healthz` and
`/readyz` on `--listen` (`HEARSAY_LISTEN`, default `:8081`; `hearsay all` takes
the flag too, because it runs this service). `/healthz` is the process being up;
`/readyz` is the database, its schema and every hosted source's own health, and
is 503 when any of them says no.

```sh
go run ./cmd/hearsay connectors --config ./config           # every configured source
go run ./cmd/hearsay connectors --source github             # one of them
curl -s localhost:8081/readyz                               # what each source says about itself
```

What it can ingest is the registry `cmd/hearsay` builds: GitHub, Discord,
Slack, Drive, Obsidian, generic tracker, agent sessions and work updates. There
is no global registry or init-time registration, so a binary's sources are
readable from its wiring ([the connector contract](docs/connector-contract.md)).
It starts one connector per configured source selected by `--source`, or all
of them when no selection is given. An unregistered type, invalid settings or
missing required credentials is a startup failure.

## Configuration

```sh
go run ./cmd/hearsay init                        # a new team's hearsay.yaml and hearsay.env
go run ./cmd/hearsay config validate ./config   # every problem, with file and line
go run ./cmd/hearsay api --config ./config      # what a service reads at startup
```

Configuration is a directory of YAML applied like GitOps, or a single file that
expands to it: what Hearsay ingests, who people are, who may decide things, and
which model answers each tier. [docs/config.md](docs/config.md) is the schema.
Two things to know before changing the loader: it is read once, at
startup, so a change to configuration is a restart; and it reports every problem
rather than the first, because fixing configuration one error at a time is what
makes it miserable.

The complete example in docs/config.md is loaded by the tests in
`internal/config`, both as one file and as a directory, and the two have to come
out the same. An example that stops working stops the build, which is the point.

## Migrations

```sh
export HEARSAY_DATABASE_URL=postgres://hearsay:hearsay@localhost:5432/hearsay

go run ./cmd/hearsay migrate up            # apply everything pending
go run ./cmd/hearsay migrate status        # applied and pending
go run ./cmd/hearsay migrate up-to 1
go run ./cmd/hearsay migrate down --i-know # dev only, and it means it

dagger api call hearsay migrate --database-url=env://HEARSAY_DATABASE_URL --action=status
```

Migrations are plain SQL in `internal/db/migrations/`, embedded in the binary
with `go:embed`, applied by `hearsay migrate` as a deploy job, and **never**
automatically on service startup — the one exception is `hearsay all`, which is
local development only and migrates for itself.

The rules that matter when you add one:

- `NNNNN_short_description.sql`, next number, and **never edit a merged
  migration** — fix it forward. A reviewer treats a modified existing migration
  as a defect.
- `-- +goose Up` and `-- +goose Down` in every file. Where a down would destroy
  something it did not create, the down section says so and fails.
- One transaction per migration; anything Postgres will not run in one (
  `CREATE INDEX CONCURRENTLY`) gets goose's `NO TRANSACTION` annotation and a
  migration to itself.
- Anything already running changes by expand-and-contract, never in one step.

Every process that reads the database checks the schema version at startup and
refuses one older than the migrations in its own binary. A database *newer* than
the binary is fine, so a rollout can be migrated forward before every replica
has been replaced.

`--database-url` also reads `HEARSAY_DATABASE_URL`, and that is the one to
prefer: a URL on a command line puts its password in the process list.

## Reading L0

```sh
go run ./cmd/hearsay l0 count                        # events by source and kind
go run ./cmd/hearsay l0 list --source github-acme    # what a source has ingested
go run ./cmd/hearsay l0 list --source github-acme --artifact acme/api#12
go run ./cmd/hearsay l0 get '<event-id-from-list>'
go run ./cmd/hearsay l0 tail --source github-acme     # follow the change feed
```

`list` prints what an event is and where it came from and no payload; `get`
prints the whole event, which is what asking for one by id means. `count`
reports what was ever ingested beside what a read returns: a tombstone hides an
event and keeps its row, and so does an operator deletion, which redacts the
row's payload in place.
`get` on either fails naming the tombstone, or the deletion and its operator.

`list` and `tail` take the same `--source`, `--kind` and `--artifact`; `get` and
`count` take none of them and say so rather than ignoring one. An artifact's
history is listed oldest first, and `--newest` is the order
[the connector contract](docs/connector-contract.md) puts revisions in, with the
current one first.

## Distillation

```sh
go run ./cmd/hearsay distiller --config ./config    # L0 to L1, until you stop it
```

The distiller waits on the private control boundary for stage admission. During
an admitted stage the pump reads the L0 change feed
and enqueues a `distill` job for the document each event belongs to; the worker
claims those jobs and builds L1 documents. Threads can also produce chat
bursts, wiki pages split at headings, and transcripts take a segmentation call
before their per-topic distillation. Optional accepted outcome judgments can
require an additional generative restatement.
Events arrive in bursts and documents do not, so the queue's dedupe on
`(kind, target)` collapses five reviews on one change proposal into one
distillation.

It is stateless and idempotent: a document is a function of the current
revisions of its artifact and of everything that hangs off it, so running it
again with the same model answer writes no changed document. A different
answer may change the derived row; stored provenance and the final re-read keep
an answer built from superseded source revisions from replacing a newer one.
Where it has got to on the feed is a row in `l0_feed_cursors`, not state in the
process — a distiller that lost its position would re-distil
everything Hearsay has ever ingested, which is a model call per artifact.

Two rules to know before changing it:

- **The prompts belong to `internal/service/distiller`, the document to
  `internal/l1`.** What may be stored in a document, how references are
  extracted and what the scrub takes out are the layer's; how a model is asked
  for a summary is the service's.
- **No test calls a provider.** The answers are recorded in
  `internal/service/distiller/testdata/fixtures`, keyed by the request, and
  replayed through the fake in `internal/llm`. Edit a prompt and the keys change:
  the package's `-record` test flag rewrites the file from the answers written
  down in `fixtures_test.go`, and without it the same test checks that what is on
  disk is what the package would send.

## Assertion

```sh
go run ./cmd/hearsay assert-worker --config ./config   # L1 to L2, until you stop it
```

The distiller enqueues an `assert` job in the transaction that writes a document
whose outcome is decided, proposed or resolved. The job is serialized: its serial
key is the first configured scope, by id, that covers the artifact's container
(`source:<id>` where none does), and topics are only matched within that key, so
two jobs that run at once never touch the same topic. The worker
shows the `assert` tier the topics the document may be continuing — reference
overlap first, then shared words in the distillations (`l2.Store.TopicsByText`,
which needs no `embed` tier), then embedding similarity where there is one, and only topics everyone who may
read the document may read — and appends a stance to one or opens a new one. During
an admitted assertion stage it seeds `l2_entities` from `code/`, and from the root directories and
CODEOWNERS files of the GitHub repositories `code/` names (read with the
source's token, which the worker's environment must carry), and from the
tracker hierarchy L0 holds: an issue `part_of` its parent, in a repository a
scope's tracker maps. It enqueues every such document it has not read, which is
what picks up documents written before it was deployed. During admission it
follows the L0 change feed (consumer `assert-worker:hierarchy`) and places each
tracker item again when its issue changes, with no model call.

The API's `assert` call enqueues the same kind of job, in the transaction that
writes an agent's L0 `assertion` event, under the scope of the topic it names;
its target is the event. The worker appends that stance with no model call:
class `agent`, authored by the agent, evidence the L1 documents it cites. During
admission it also enqueues every `assertion` event no stance was appended from.

Four rules to know before changing it:

- **A stance is never overwritten.** A new one supersedes its own document's
  earlier stance on the topic where there is one — a re-distilled document
  replaces what it said, it does not answer what came after — and otherwise the
  newest live stance on its topic stated no later than it; a document read late
  forks the chain rather than rewriting a later stance. The one update is an
  operator deletion's redaction of a superseded stance's position and of a
  topic's name.
- **Re-reading a document is idempotent twice over.** `l2_asserted` records
  which version (`distilled_at`) was read, so a restart makes no model call; and
  topic and stance ids are derived from what produced them — a stance's from its
  topic, document, position, document version and recorded tier, an asserted
  one's from its topic and event — so a retry of the same reading writes
  nothing. A new document version records a new stance even when its position
  text is unchanged.
- **An asserted stance was not read from what it cites.** Its origin is its
  `assertion` event (`l2_stances.assertion`), not its first piece of evidence,
  so a later reading of a cited document neither retires it nor is taken for
  its own, and it ranks as class `agent` whatever it cites.
- **No test calls a provider**, as for the distiller: the answers are written
  down in `fixtures_test.go` and the `-record` test flag writes them to
  `testdata/fixtures`.

## Topic operations

```sh
go run ./cmd/hearsay topics list api --config ./config --principal kyle
go run ./cmd/hearsay topics merge <from-topic> <into-topic> --config ./config --principal kyle
go run ./cmd/hearsay topics split <topic> --stance <id> --stance <id> --name "the new topic" --config ./config --principal kyle
go run ./cmd/hearsay topics undo <operation-id> --config ./config --principal kyle
go run ./cmd/hearsay topics ops --scope api --since 2026-09-01T00:00:00Z --json --config ./config --principal kyle
```

A person corrects the assertion worker's topics by hand: merge two topics,
split stances off onto a new one, undo either. Each is one row appended to the
scope's ledger by `l2.Operate`, which holds the scope's `assert` serial key
while it decides, and changes no topic or stance row;
every read replays the ledger. The
`--principal` is a configured human the scope's `ratified_by.principals`
names, and they see only what `stance_history` would show them: a topic, a
stance or an operation they may not read is refused as one that does not exist.
Stance ids for `split` come from `stance_history`. There is no dry run; undo
is how a mistake is taken back, and an undo that a later operation still in
force is in the way of fails until that one is undone.

## Evaluation

```sh
go run ./cmd/hearsay eval --config ./config
go run ./cmd/hearsay eval --scope api --since 2026-09-01T00:00:00Z --until 2026-09-24T00:00:00Z --json --config ./config
```

`hearsay eval` prints the evaluation metrics (`internal/eval`) for an
operator: aggregates and ids, never content, so it takes no principal. Time to
ratification is `l2.Store.Ratifications`, which replays each topic's standing
through `l2.Stand` over the times its stances, gestures, undos and document
readings were recorded; the merge and split rate reads the topic ledger. The
drill-down rate, conflict-flag precision and next actions read the audits and
`next_action` events of the window through `l0.Store.Timeline`, and decode
only their ids and call names. The tests set `created_at` on the rows they
seed, since the replay reads recorded times and not the order rows were
written in; a next action's time is its revision's edit time. A new metric is a new section of
`eval.Report`, and a field of its JSON is never renamed.

## Search

`l1.Store.Search` is hybrid retrieval over the document table and the whole of
what design.md's `search(scope, query)` does: it returns documents, not answers.
The API exposes it as `POST /v1/search` and the MCP `search` tool through the
shared call layer. When an `embed` tier is available, each search makes one
model call to embed the query; it never asks a model to synthesize an answer.
The shipped provider catalogue has no embedding adapter, so this binary uses
full-text search alone.

Two halves, ranked separately and fused by reciprocal rank: similarity over the
embedding of `text`, and Postgres full text over `raw_text`. Ranks rather than a
weighted sum of the two scores, because a lexical density and a cosine distance
are not comparable and neither is stable across queries.

Three rules to know before changing it:

- **The filter is inside both halves, never around the result.** A document the
  caller may not read must not take a rank: filtering afterwards would let one
  push a document they may read out of the candidates, which is a leak you
  cannot see (docs/design.md#access-control). Who a caller is, and what grants
  they hold, is `l1.ReaderFor` and nothing else.
- **The query is every word of it.** `websearch_to_tsquery` is what reads it, so
  a quoted phrase, `or` and a leading `-` all work and no input is a syntax
  error — and a document holding some of the words is not a match. Recall is the
  other half's job.
- **A vector is a function of the text it was made from.** `Put` clears a
  document's embedding whenever it writes different `text`, so what needs
  embedding is what has no vector, and `Store.Embed` fills that in with a
  compare-and-set on the text it embedded. A deployment with no `embed` tier
  configured writes no vectors at all and searches on full text alone
  (docs/config.md).

## Layout

`cmd/hearsay` holds the subcommands and nothing else. `internal/service/*` holds
the four processes. The layer packages — `internal/l0` through `internal/l3`,
plus `internal/bundle` — hold the work the services call, and the supporting
packages (`internal/connector`, `internal/llm`, `internal/queue`, `internal/db`,
`internal/config`, `internal/principal`, `internal/telemetry`) sit beside them.

**Every top-level package has a README** saying what belongs in it and what does
not. Read the one for the package you are changing, and update it when the
answer changes. That is where the boundaries are written down; nothing else
enforces them. Subpackages — the four under `internal/service`, the
provider adapters and their catalogue under `internal/llm`, and the per-source
connectors — document themselves in package comments. The distiller also has
a README for its segmentation and optional outcome rules.

## Conventions

### Errors

- Return errors; do not log and return. Wrap with `fmt.Errorf("doing x: %w", err)`
  so the chain reads as a path from the top.
- Error strings are lowercase and unpunctuated, and say what failed rather than
  that something failed.
- Compare with `errors.Is` and `errors.As`. `errorlint` fails the build on `==`
  against a wrapped error.
- Nothing panics outside `main`, and `main` panics only on a programming error.
- A partial failure that a caller can act on is a value, not an error: the
  bundle drops a section rather than failing the read.

### Context

- `ctx context.Context` is the first parameter of every function that does IO or
  can block. It is never stored in a struct.
- No `context.TODO()` in shipped code.
- Every goroutine has an owner that can cancel it and wait for it. Go gives you
  no structured concurrency, so this is a convention and a review point.
- The logger travels in the context. Add fields once, where the work starts,
  with `telemetry.With(ctx, "job_kind", kind)`.

### Tests

- Table-driven, named cases, subtests, no assertion framework:

  ```go
  tests := []struct{ name string; in X; want Y }{...}
  for _, tt := range tests {
      t.Run(tt.name, func(t *testing.T) { ... })
  }
  ```

- Test the exported surface of a package. Reaching into unexported internals to
  make a test easy usually means the boundary is wrong.
- Failure messages say what was called, what came back and what was wanted:
  `t.Errorf("Run(%q) = %v, want nil", args, err)`.
- Use `t.Context()`, `t.Setenv` and `t.TempDir` rather than rolling your own.
- Every bug fix comes with the test that fails without it. Before you push,
  undo the fix and watch the test fail — a regression test that passes either
  way guards nothing.
- Integration tests that need Postgres carry the `integration` build tag, and
  read the connection URL from `HEARSAY_DATABASE_URL`. The Go module's
  `test` check brings a migrated database up and sets it. Tests never build a
  schema of their own — they run the real migrations, so a missing migration
  fails CI instead of hiding.

### Model calls

**No test calls a model provider.** Model work happens at write time — apart
from the one embedding call `search` makes to turn a query into a vector —
behind the tier registry in `internal/llm` (`distill`, `assert`, `embed`), and tests use
the fake with a recorded fixture checked into the repository. Fixtures are
authored answers or deliberately captured responses, reviewed like code. The workers' `-record` tests regenerate files from answers authored
in `fixtures_test.go`, with no live call. A test that would silently make a live
call is a bug in the test.

A fixture is a JSON file under the package's own `testdata`, keyed by the
request it answers (`llm.FixtureKey` computes the key, and the miss prints the
one to record). `llm.LoadFixtures` refuses a recording that does not describe a
call this abstraction could have made — an answer that does not satisfy the
schema its request asked for, two recordings of one request — so a broken
fixture fails where it is loaded rather than where it is replayed.

### Logging

`log/slog`, taken from the context, never a package-level `slog.Info`. Use the
standard field names listed in
[internal/telemetry](internal/telemetry/README.md) so lines from different
services join up, and one `info` line per completed unit of work
rather than a narration of steps.

Never log L0 `payload`, L1 `text` or `raw_text`, prompts or completions at
`info` or above. Never log credentials, tokens or webhook signatures at any
level. Log ids and let whoever is debugging follow them to the row, where the
ACL still applies. This is access control, not style.

### Dependencies

The standard library is the default. Add a dependency when it carries
real weight — a database driver, a migration tool — not for a convenience
wrapper. Say why in the pull request. Run `go mod tidy`; CI checks that `go.mod`
and `go.sum` are unchanged by it.

The module has five direct third-party dependencies:
`go.yaml.in/yaml/v3` parses the configuration format,
`github.com/jackc/pgx/v5` is the Postgres driver,
`github.com/pressly/goose/v3` applies the migrations,
`github.com/gorilla/websocket` carries Discord Gateway and Slack Socket Mode
connections, and `github.com/kpenfound/agentcore` runs the `claude-sbx`
provider's sandboxed Claude Code call. `go.mod` also lists their indirect
dependencies.

## Changing a decision

The subcommand names, the model tier names, the `Run(ctx, cfg, deps) error`
signature and the L0 event shape are contracts that other work depends on.
Changing one is a breaking change: say so in the pull request description, and
update [docs/design.md](docs/design.md) where it describes the contract.

The L0 event shape and the interface a connector implements are specified in
[docs/connector-contract.md](docs/connector-contract.md), which third parties
build against. Adding an optional payload field or a core kind is additive and
only needs that document and `internal/connector` changed together; anything a
connector outside this repository would have to react to is a breaking change,
called out in the pull request description.

## Pull requests

- Small commits with messages that say why, not what the diff already shows.
- The description says what changed, how you tested it, and any choice you made
  that the issue left open — reviewers rule on those, and stating one costs
  nothing while a silent one costs a round.
- `dagger check` passes before you push. Where Dagger cannot run, say so in the
  description.
- A change to what the binary does was tried, with `dagger api call hearsay qa`
  or `playground`, and the pull request says how.
- Merge `main` into your branch before opening or updating a pull request.
