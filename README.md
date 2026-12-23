# Hearsay

Hearsay is a memory service for one owner's agents. Agents post what they
record about their work: projects, workstreams, updates, documents and
decisions. Hearsay keeps every record, distills the long ones with a small
model, and serves it back as context bundles and search.

It runs as two processes beside a Postgres database: `hearsay api`, which
serves the hooks agents post to and the calls they read with, and
`hearsay distiller`, which summarises documents through an OpenAI-compatible
completions endpoint such as Ollama.

- [Design](docs/design.md): what Hearsay holds, how it is read, and what it
  does not do.
- [Configuration](docs/config.md): the one `config.toml`.
- [Telemetry](docs/telemetry.md): the spans it emits.
- [`client`](client): the Go package a program uses to post and read, and
  [`client/hearsaytest`](client/hearsaytest), a stand-in for that program's
  tests.

## Run it

```sh
export HEARSAY_DATABASE_URL=postgres://hearsay:secret@localhost:5432/hearsay
export HEARSAY_OWNER_TOKEN=$(openssl rand -hex 32)
hearsay migrate up
hearsay api --config config.toml &
hearsay distiller --config config.toml &
```

## Explore it

The owner's commands call the API at `HEARSAY_URL` with the token in
`HEARSAY_OWNER_TOKEN`. Each prints a table, or the API's own answer with
`--json`, and the reading ones take `--as <agent>` to show what that agent
may see.

```sh
hearsay status
hearsay sources
hearsay entities osmia-work
hearsay docs --scope work:osmia-work:p1
hearsay doc l1:osmia-work:p1:document:spec
hearsay decisions --scope work:osmia-work:p1
hearsay search "retry cap" --as osmia
hearsay bundle work:osmia-work:p1
hearsay redistill --model old-model
hearsay delete l1:osmia-work:p1:update:u7 --yes
```

## Develop

Use the Dagger v1.0.0 CLI and engine. `dagger check` runs tests against a
migrated Postgres with the race detector, plus lint, formatting, `go mod tidy`
and generated-file checks. Tests run only inside Dagger. `dagger check -l`
lists the checks.
[AGENTS.md](AGENTS.md) has the guidelines for changing the code.
