# Deploying Hearsay

How to run Hearsay for a team: on one host with Docker Compose, or on
Kubernetes with the Helm chart ([Kubernetes with Helm](#kubernetes-with-helm)).
Those are the shipped forms. The `claude-sbx` provider needs the host's `sbx`
and the owner's Claude Code login, so it cannot run in either; see
[The claude-sbx provider on a host](#the-claude-sbx-provider-on-a-host). Most of
this guide is about Compose. The chart deploys the same shape, and the sections
on the image, the environment, TLS, webhooks and replicas apply to both.

The Compose files are in [`deploy/compose/`](../deploy/compose/):

| File | What it is |
|---|---|
| `compose.yaml` | Postgres, the migration job and the four services. |
| `env.example` | Every variable the deployment reads, with the service that reads it. Copied to `.env`, which is never committed. |
| `config/hearsay.yaml` | An example configuration that runs with no source credentials. Replace it with your own. |
| `hearsay.service` | A systemd unit that starts and stops the whole project ([Start at boot with systemd](#start-at-boot-with-systemd)). |

This is the production shape: four containers from one image, one per service,
and never `hearsay all`, which is for development only. Development uses the same retained Compose ownership and storage contracts,
with an image built by Dagger; see
[the development commands](../CONTRIBUTING.md#retained-development-stack).

## What runs

| Service | Command | Listens on | Published | Reads |
|---|---|---|---|---|
| `postgres` | pgvector on Postgres 16 | 5432 | no | `POSTGRES_PASSWORD` |
| `migrate` | `hearsay migrate up`, then exits | — | — | `HEARSAY_DATABASE_URL` |
| `inbox-init` | Creates the owner directory and permissions, then exits | — | — | No credentials |
| `connectors` | `hearsay connectors` | 8081: hooks and probes; 8084: private control | `127.0.0.1:8081` | `.env` |
| `distiller` | `hearsay distiller` | 8082: `/healthz`, `/readyz` | no | `.env` |
| `assert-worker` | `hearsay assert-worker` | 8083: `/healthz`, `/readyz` | no | `.env` |
| `api` | `hearsay api` | 8080: `/v1/<call>`, `/mcp`, `/discord/<source id>/interactions`, `/healthz`, `/readyz` | `127.0.0.1:8080` | `.env` |

Postgres is pgvector on Postgres 16, the minimum Hearsay supports. Pin its image
by digest for production; a major version change is a dump and restore. Its
healthcheck connects over TCP, because the image's first-start initialisation
serves on the socket alone and would pass a socket check before restarting.
Postgres keeps its data on the named volume `pgdata`. Every Hearsay service
waits for Postgres to be healthy and for `migrate` to exit 0. Each has a Docker
healthcheck on its own `/readyz`. Readiness reports local initialization,
retained storage, private control reachability and last-known stage/source/model
failures. It performs no Postgres operation and does not establish continuous
database reachability. Every service validates the schema at startup.
`/healthz` answers 200 whenever the HTTP process is up.

The connectors process is the sole inbox owner and processing coordinator. It
mounts the named `hearsay-${HEARSAY_DEPLOYMENT}-inbox` volume at
`/var/lib/hearsay`. The `inbox-init` job creates `inbox/` owned by uid/gid 65534
with mode 0700 before the owner starts. The database file is mode 0600.
The volume survives `docker compose down`; never use `down --volumes`.
API and workers have no inbox mount. They connect to `http://connectors:8084`
with the same stable deployment identity, configuration digest and private token.
Port 8084 is never published. Keep the Compose network restricted to trusted
services; an untrusted container on it could read this plain HTTP traffic.

The four services have read-only root filesystems and writable temporary `/tmp`.
Clients wait for an authenticated private status response before launching their
service subcommand. The check uses no Postgres operation and accepts an available
owner even when its processing or capacity status needs attention, so workers can
start and recover that condition. It retries bounded calls for up to about 90
seconds and exits on continued failure or cancellation. Identity or credential
mismatches never admit a service.

They run as `nobody` and read their configuration from
`/etc/hearsay`, a read-only bind mount of `./config`, through
`HEARSAY_CONFIG`. Only the API and the connectors are published, on the host's
loopback interface only. The distiller and the assertion worker have no port
outside the compose network, and neither does Postgres.

## First deployment

On a host with Docker Engine and a current Compose v2 plugin
(`compose-smoke` below runs v2.40):

1. Copy `deploy/compose/` to the host. That directory is the compose project.
2. Pick the image (next section).
3. Write the configuration into `config/`, replacing the example (see
   [Configuration](#configuration)).
4. Write `.env` (see [The env file](#the-env-file)) and `chmod 600 .env`.
5. Start it:

   ```sh
   docker compose up -d --wait
   docker compose ps -a          # migrate: exited (0); the rest: healthy
   ```

   `--wait` returns once Postgres and all four services are healthy and the
   migration job has exited successfully; a failure stops the deployment.
6. Put the TLS proxy in front (see [TLS](#tls-in-front-of-the-api)), and point
   the webhooks at it (see [Webhook ingress](#webhook-ingress)).

## Choosing the image

The [release workflow](../.github/workflows/publish.yml) runs when a `v*` tag
is pushed. It calls Dagger's `hearsay publish` with that tag as the version,
producing `ghcr.io/kpenfound/hearsay:<tag>`: one multi-architecture manifest for
`linux/amd64` and `linux/arm64`. The same image runs every service and the
migration job; the subcommand is the argument. There is no `latest`.

Choose a tag actually listed in the
[GHCR package's versions](https://github.com/kpenfound/hearsay/pkgs/container/hearsay),
then open its successful
[Publish release image run](https://github.com/kpenfound/hearsay/actions/workflows/publish.yml).
The run log and Summary show the digest-qualified address and the smoke check
on both platforms. A repository tag alone is not proof of an image: only a tag
whose workflow run succeeded has one. All concrete versions in examples,
including `v0.10.0`, are illustrative, not a claim that they exist.
After the first publish, the owner must set the GHCR package's visibility to
Public in Package settings for pulls without credentials.

Set `HEARSAY_IMAGE` in `.env` to the whole reference. Pin the digest-qualified
address from the run, shaped like
`ghcr.io/kpenfound/hearsay:<tag>@sha256:<digest>`, to keep the deployment fixed.
Also export that same reference in your shell for the `docker run` commands
below. For example, replace the placeholder with the address you found:

```sh
export HEARSAY_IMAGE='ghcr.io/kpenfound/hearsay:<tag>@sha256:<digest>'
docker run --rm "$HEARSAY_IMAGE" version
```

It prints `hearsay <tag> (commit ..., built ...)`; the version field is exactly
the pushed tag. In a running Compose project, check it with
`docker compose run --rm --no-deps api version`. For forks and other registries,
the manual [Publishing a release image](../CONTRIBUTING.md#publishing-a-release-image)
path remains available; pin the digest that manual `publish` call prints.

The Postgres image is `pgvector/pgvector:pg16` in `compose.yaml`. Pin it to a
digest there too for production. Any pgvector build of Postgres 16 or later
works. A stock Postgres image fails the first migration, which
creates the `vector` extension. A major-version change of Postgres is a dump
and restore, not a tag edit.

## Configuration

`./config` is the configuration repository: either one `hearsay.yaml` or the
directory form. [docs/config.md](config.md) is the schema. The example in
`deploy/compose/config/` exists so the stack starts with no source credentials.
It ingests nothing but agent sessions and its principals are placeholders, so
replace it.

`hearsay init` writes a team's first configuration and its env file. It needs
no database, and it runs from the image. Run from `deploy/compose` with
`HEARSAY_IMAGE` exported as above. The checkout includes an example
`config/hearsay.yaml`; `--force` replaces it and any existing `hearsay.env`,
generating new API tokens. Preserve any configuration or tokens you need
before this first setup:

```sh
docker run --rm -it --user "$(id -u):$(id -g)" -v "$PWD:/work" -w /work \
  -e HEARSAY_GITHUB_TOKEN -e HEARSAY_DISCORD_TOKEN -e HEARSAY_DRIVE_CREDENTIALS \
  -e HEARSAY_SLACK_BOT_TOKEN \
  "$HEARSAY_IMAGE" init --force --out config/hearsay.yaml --env-file hearsay.env
chmod -R a+rX config
docker run --rm -v "$PWD/config:/etc/hearsay:ro" "$HEARSAY_IMAGE" config validate /etc/hearsay
```

The services run as `nobody` (uid 65534), so every file in `config/` has to be
readable by others (`chmod -R a+rX config`). Keep secrets out of it: it is
mounted into every service, and a configuration names environment variables,
never their values.

**The `claude-sbx` model provider is not available in these deployments.** It
answers a tier through Claude Code in a Docker Sandbox (`sbx`) with the machine
owner's stored login ([docs/config.md](config.md#the-claude-sbx-provider)), so it
works only where Hearsay's processes run directly on a host that has `sbx` and
that login. A container has neither and cannot reach a sandbox host, so neither
the Compose stack nor the Helm chart can use it: a tier set to `claude-sbx`
there makes `distiller`, `assert-worker` and `api` refuse to start. These
deployments ship, and expect, the default `anthropic` provider and its
`ANTHROPIC_API_KEY`.

## The env file

`.env` sits beside `compose.yaml`. Compose reads it twice: to fill in the
`${...}` references in `compose.yaml`, and as the `env_file` of the four
Hearsay services. Postgres receives only `POSTGRES_PASSWORD`, and the
migration job only `HEARSAY_DATABASE_URL`. Start from `env.example`, or from
the `hearsay.env` that `hearsay init` wrote, plus the deployment block of
`env.example`. Fill the empty source/model credentials and retain the generated
principal token names; the example names may differ from your configuration.

| Variable | Read by | Value |
|---|---|---|
| `HEARSAY_IMAGE` | compose | **Supply.** The image reference. `env.example`'s value is an example. |
| `POSTGRES_PASSWORD` | `postgres` | **Supply** (`openssl rand -hex 32`). Used only when the volume is first created; changing it later is an `ALTER ROLE`. |
| `HEARSAY_DATABASE_URL` | `migrate`, all four services | **Supply**: `postgres://hearsay:<password>@postgres:5432/hearsay?sslmode=disable`, with the password percent-encoded if it needs it. |
| The `token_env` of every human and agent | `api`, all of them; `connectors`, agents' for `agent` sources and permitted posters' for `work` sources | **Supply** one random, distinct value each (`openssl rand -hex 32`). `hearsay init` generates them. The names are the configuration's; `HEARSAY_OPERATOR_TOKEN` and `HEARSAY_ASSISTANT_TOKEN` are the example's. |
| `ANTHROPIC_API_KEY`, or a tier's `api_key_env` | `distiller`, `assert-worker`, `api` | **Supply.** Each builds the model tiers at startup and refuses to start without the key. |
| `HEARSAY_JEV_API_KEY`, or `llm.judgments.api_key_env` | `distiller`, `assert-worker` | **Supply.** Jev's key; both refuse to start without it, and without `llm.judgments.model` in the configuration. Never needed by API, connectors or migrate. |
| `HEARSAY_GITHUB_TOKEN` | `connectors`; `assert-worker` for a GitHub source that is not `read_only` or that `code/` names | **Supply** if the configuration names it. |
| `HEARSAY_GITHUB_WEBHOOK_SECRET` | `connectors` | **Supply** if the configuration names it: the secret the webhooks sign with. |
| `HEARSAY_DISCORD_TOKEN` | `connectors`; `api` for a Discord source with `application_id` and `public_key` that is not `read_only` | **Supply** if the configuration names it. |
| `HEARSAY_SLACK_APP_TOKEN`, `HEARSAY_SLACK_BOT_TOKEN` | `connectors` | **Supply** if the configuration names them: the Slack app's app-level token (`xapp-…`) and bot token (`xoxb-…`). |
| `HEARSAY_TRACKER_TOKEN` | `connectors` | **Supply** if the configuration names it: the bearer token a generic tracker source's sender posts with (`openssl rand -hex 32`). |
| `HEARSAY_DRIVE_CREDENTIALS` | `connectors` | **Supply** if the configuration names it: the service account's JSON key, on one line, in single quotes. |
| `HEARSAY_DEPLOYMENT` | All four services | Stable identity for private peers and retained volume naming; never change during replacement. |
| `HEARSAY_CONTROL_TOKEN` | All four services | Distinct private service credential, at least 32 bytes; use `openssl rand -hex 32`. |
| `HEARSAY_DISTILL_QUIET` | `distiller` | Optional Go duration, default `30s`. Debounce distillation per document until quiet; `0` disables. |
| `HEARSAY_DISTILL_MAX_DELAY` | `distiller` | Optional Go duration, default `5m`. Caps the debounce from the first enqueue until the job becomes due; must be at least the quiet period when enabled. Worker poll and distillation time follow. |
| `HEARSAY_LOG_LEVEL`, `HEARSAY_LOG_FORMAT` | all four services | Optional. `info` and JSON (the format when there is no terminal) by default. |
| `HEARSAY_INSTANCE` | all four services | Optional. The replica name on every log line; the container's hostname by default. |

The source-credential names are the ones `hearsay init` writes, and for the
generic tracker the one [docs/config.md](config.md#generic-tracker-source) uses. A configuration
can name any variable in `secrets:` and `token_env`, and whatever it names is
what the services read. Every service receives all of `.env`, because only the
configuration knows which names it uses.

`HEARSAY_CONFIG` is set by `compose.yaml` and does not belong in `.env`.
Neither do the listen addresses (`HEARSAY_API_LISTEN`, `HEARSAY_LISTEN`,
`HEARSAY_DISTILLER_LISTEN`, `HEARSAY_ASSERT_WORKER_LISTEN`): the ports and
healthchecks assume the defaults.

Exported shell variables override `.env` when Compose fills `${...}` references.
Keep the shell's `HEARSAY_IMAGE` in sync with `.env`, or unset it before
`docker compose up` so the file selects the image.

Compose expands `$` in an unquoted value, so single-quote a value that contains
one. Keep `.env` mode 0600 and out of version control. Whoever can read it, or
run `docker compose config` in the project, holds every credential Hearsay has.

## Migrations

Migrations run only in the `migrate` job, never when a service starts. The job
runs `hearsay migrate up` from the image being deployed. The services depend on
it completing successfully, so a failed migration leaves them stopped or on the
old version, and `docker compose logs migrate` says why. Each service checks the
schema version at startup and refuses a database that is behind its binary. A
database ahead of the binary is accepted, which is what lets a rollout migrate
first. Two concurrent `migrate up` runs are safe: goose's advisory lock makes
the second wait.

`docker compose up` runs the job every time. With nothing pending it applies
nothing and exits 0. To look without changing anything:

```sh
docker compose run --rm migrate migrate status
```

To roll forward in steps, which a release note may ask for, run
`docker compose run --rm migrate migrate up-to <n>` before bringing up the new
image. `migrate down` refuses without `--i-know` and is for development:
recovery in production is a restore.

Back up Postgres before an upgrade. Accepted work and recovery state also require
a stopped-owner inbox backup ([Storage and recovery](#storage-and-recovery)):

```sh
docker compose exec -T postgres pg_dump -U hearsay -Fc hearsay > hearsay-$(date +%F).dump
```

## Upgrading

Use a maintenance interval. All four service images must use the same private
protocol, receipt and inbox schema. Recreate each process only after the old
process has stopped. Do not run a rolling mixture of pipelines, use a second
Compose project against the same database, or start another owner on a copied
inbox. The exclusive store lock protects one file, not independent copies.

For an initial conversion from immediate ingestion, stop the entire existing
pipeline before running migrations or starting these services. Preserve the
original Postgres backup and source checkpoints. Producers must retry with their
original identities after downtime. A 202 response from this deployment means
local durable acceptance; it does not mean that L0 or derived knowledge is ready.

For a compatible image replacement with unchanged configuration:

1. Pause upstream producers and public API traffic at the TLS proxy. Include
   read traffic because protected reads append required audits. Keep those
   routes disabled through the replacement. Stop any independent CLI mutations.
2. Optionally drain using [Drain and rollback](#drain-and-rollback). A compatible
   retained-storage restart can recover pending records without a full drain.
3. Stop all services before changing the image, and take the stopped-owner backup:

   ```sh
   docker compose stop -t 60 api distiller assert-worker connectors
   docker compose ps -a
   ```

   Confirm all four are stopped. If the owner was killed, recovery may wait for
   recorded execution leases and resolve uncertain commits through Postgres.
4. Set the new digest-qualified `HEARSAY_IMAGE` in `.env`. Clear any shell
   override, then migrate separately and start matching services:

   ```sh
   unset HEARSAY_IMAGE
   docker compose pull
   docker compose run --rm migrate migrate up
   docker compose up -d --wait
   docker compose exec -T api hearsay window-status
   ```

5. Check the local probes and recorded window progress, then restore traffic.
   A pending interrupted window keeps its cutoff and resumes before the next
   quarter-hour window. Later accepted arrivals remain for a later window.

Do not change the deployment identity, database, retained volume or configuration
digest as part of an image replacement. See [Changing configuration](#changing-configuration).

## Start at boot with systemd

Compose's `restart: unless-stopped` already brings the containers back after a
reboot, once Docker is up. `hearsay.service` is optional. It adds one
`systemctl` handle for the whole stack, ordering after Docker and the network,
and a `systemctl stop` that really stops the stack and keeps it stopped.

1. Copy `deploy/compose/` to `/opt/hearsay` with `.env` and `config/` filled in
   as under [First deployment](#first-deployment). To keep the project
   elsewhere, edit `WorkingDirectory` in the unit. If `command -v docker` is
   not `/usr/bin/docker`, edit the path in `ExecStart` and `ExecStop` too.
2. Install the unit and enable it:

   ```sh
   sudo cp /opt/hearsay/hearsay.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now hearsay
   ```

Day to day:

```sh
systemctl status hearsay
sudo systemctl stop hearsay      # docker compose down
sudo systemctl start hearsay     # docker compose up -d --wait
```

The unit is `Type=oneshot` with `RemainAfterExit=yes`: it is active once
`docker compose up -d --wait` returns, so a start that leaves a service
unhealthy or fails the migration job fails the unit. `docker compose ps -a`
shows the services themselves. A `docker compose down` run by hand leaves the
unit reported active; use `systemctl stop` and `start` to keep the two in step.

- Per-service logs stay in `docker compose logs`. The journal
  (`journalctl -u hearsay`) holds only the output of the start and stop
  commands.
- `systemctl stop` runs `docker compose down` without `--volumes`, so the
  `pgdata` and inbox volumes survive every stop. Nothing in the unit removes
  either volume.
- Configuration changes follow the stopped-pipeline procedure in
  [Changing configuration](#changing-configuration). The unit has no reload.
- Under systemd no shell exports reach Compose, so `.env` alone selects
  `HEARSAY_IMAGE`. Upgrade as in [Upgrading](#upgrading), with
  `docker compose up -d --wait` run in `/opt/hearsay`. The active unit is not
  restarted by it, and `systemctl start` does nothing while the unit is active.

## TLS in front of the API

The API authenticates every call with a bearer token per principal and
serves plain HTTP. Anyone who sees a request can replay the token, so the API
is reached only through a TLS terminator. That is why `compose.yaml` publishes
it on `127.0.0.1` and not on every interface. Put the proxy on the same host,
or add it to the compose project and remove the published port. The hop from
the proxy to Hearsay has to be one nobody else can read: loopback, or the
compose network.

Health endpoints are unauthenticated, and the connectors' `/readyz` names every
source and its status. Route only what callers and sources need through the
proxy. With [Caddy](https://caddyserver.com), which gets and renews its own
certificate:

```caddy
hearsay.example.com {
	handle /hooks/* {
		reverse_proxy 127.0.0.1:8081
	}
	handle /v1/* /mcp /mcp/* /discord/* {
		reverse_proxy 127.0.0.1:8080
	}
	respond 404
}
```

Any proxy works. It has to pass request headers and bodies through
unchanged: the API reads `Authorization` and the `Hearsay-*` headers, and
GitHub webhooks and Discord interactions are verified by a signature over the
exact bytes. It also has to allow at least 30 seconds for a response, because
`watch` holds a request open for up to 25 seconds. `hearsay.example.com` is an
example hostname.

## Webhook ingress

The connectors service polls or streams most sources, and those need only
outbound access. Slack is one of them: its Socket Mode connection is dialed from
the connectors, so it needs no ingress. The sources that push to Hearsay need a public HTTPS URL
through the proxy:

| Source | Delivers to | Configure |
|---|---|---|
| GitHub (`type: github`) | `https://<host>/hooks/<source id>` on the connectors | A repository or organization webhook, content type `application/json`, the secret in the configuration's `webhook_secret` variable, for the events [docs/config.md](config.md#github-source) lists. |
| Google Drive (`type: drive`) | `https://<host>/hooks/<source id>` on the connectors | `settings.notification_url`, set to that URL. Without it the connector polls on `refresh`. |
| Generic tracker (`type: tracker`) | `https://<host>/hooks/<source id>` on the connectors | Your tracker sender posts tickets and comments with the configured bearer token; see [Generic tracker source](config.md#generic-tracker-source). |
| Agent sessions (`type: agent`) | `https://<host>/hooks/<source id>` on the connectors | Agents post their session events there with their own bearer token. An agent inside the compose network can post to `http://connectors:8081/hooks/<source id>` instead. |
| Work updates (`type: work`) | `https://<host>/hooks/<source id>` on the connectors | Factories and agents post with their principal bearer tokens. Restrict ingress to the posting clients; a tailnet URL is sufficient when all posters can reach it. |
| Discord commands | `https://<host>/discord/<source id>/interactions` on the **API** | The application's Interactions Endpoint URL in the Discord developer portal, for a Discord source whose settings name `application_id` and `public_key` and that is not `read_only`. Discord's messages and reactions arrive over the Gateway, which is outbound. |

For a tailnet deployment, expose the API and the work source on the same
host, routing just the work hook to the connectors listener (source id
`projects`):

```sh
tailscale serve --bg http://127.0.0.1:8080
tailscale serve --bg --set-path /hooks/projects http://127.0.0.1:8081/hooks/projects
```

Tailnet access does not replace the poster's bearer token. Public providers
such as GitHub still need a publicly reachable webhook endpoint.

Obsidian (`type: obsidian`) reads a vault from disk. Mount it read-only into
the connectors container at the configuration's `settings.root` with a
`compose.override.yaml` beside `compose.yaml`, which Compose reads on its own:

```yaml
services:
  connectors:
    volumes:
      - /srv/vault:/mnt/vault:ro
```

The vault has to be readable by uid 65534.

## Replicas and serialization

Supported deployments run exactly one owner/coordinator, one API, one distiller
and one assertion worker. Compose fixes container names so `--scale` cannot
create another instance. Helm rejects replica counts other than one, including
zero, and uses `Recreate`. Job concurrency inside a worker retains its existing
transaction, lease and serial-key protections.

Do not add another owner, share the embedded store with clients, or mount it
through NFS/RWX storage. Source sharding requires explicit client roles, disjoint
source selections and private routing; it is outside the shipped Compose and
Helm layouts. Copying the owner service with `extends` is unsafe.

## Changing configuration

Every process reads the same configuration at startup. Private messages and the
retained inbox bind to its digest; mismatched peers and an owner opening a store
with another digest are refused. Reverting only one pod or editing a mounted
ConfigMap leaves the deployment unavailable. Never edit inbox metadata, discard
its file, or clear authorization/deletion fences to make a new config start.
Direct database permission or policy edits need the same stop.

Validate the proposed configuration before maintenance:

```sh
docker run --rm -v "$PWD/config:/etc/hearsay:ro" "$HEARSAY_IMAGE" config validate /etc/hearsay
```

A restart with the original configuration and retained storage needs nothing
else. To start with a changed one, stop every service and move the retained inbox
to it with `hearsay reconfigure`. Never edit only one service's copy: the change
also decides who may read what, so it takes effect for the whole deployment at
once.

`reconfigure` takes the exclusive storage lock, so it refuses while an owner runs.
It needs the previous configuration, the next one, the owner's storage settings,
the same deployment identity and database URL as the services, and
`--services-stopped` as your confirmation that all four are stopped everywhere.
Storage cannot see a client that is still running; its private requests are
refused after the move, but stop it first. In one local transaction, held under
the authoritative commit barrier, it:

- keeps every pending event and audit, receipt and deduplication identity, source
  checkpoint, deletion and re-sync obligation, and the active window's identity
  and cutoff, which restarts from ingestion;
- ends the reservations and execution leases of the stopped processes, and
  advances the ownership fence so that none of them can commit;
- starts trust over. The changed configuration is no evidence that access lists
  are reconciled: startup fences every retained source record and obligation
  again, and reads and watches are refused until a processing window under the
  new configuration has verified every source of both configurations.

The result is one JSON object: `applied`, the `from` and `to` digests, the
reservations `released` and the records `pending`. Interrupting it before the
commit leaves the storage bound to the previous configuration and after it to the
next; run the same command again to find out, and `applied` is `false` when it
had already moved. It refuses, and changes nothing, while a source that the next
configuration does not host, hosts as another type or no longer allows a container
of still has accepted records or an unsettled deletion or re-sync. Drain first
with the previous configuration ([Drain and rollback](#drain-and-rollback)), or
keep that source until its work settles. Records already in Postgres stay when a
source is removed; [delete](design.md#deletion-and-provenance) them if they should
not.

With Compose, keeping the configuration the storage is bound to:

```sh
docker compose stop -t 60 api distiller assert-worker
docker compose stop -t 60 connectors
cp -R config config.previous                 # before editing config/
"${EDITOR:-vi}" config/hearsay.yaml
docker run --rm -v "$PWD/config:/etc/hearsay:ro" "$HEARSAY_IMAGE" config validate /etc/hearsay
docker compose run --rm --no-deps -v ./config.previous:/etc/hearsay-previous:ro connectors \
  reconfigure --previous-config /etc/hearsay-previous --services-stopped
docker compose up -d --wait
docker compose exec -T api hearsay window-status | jq '{state, security, last_successful}'
```

Repeat the last command until `security.fences` is empty and a generation has
completed; reads answer 503 until then. Take the paired backup of
[Storage and recovery](#storage-and-recovery) before the move. To roll back, stop
the services, exchange the two directories and run the same steps: it is another
move, and it keeps what was accepted in between. Restoring the old inbox instead
would lose that.

`--source` repeats the connectors process's own `--source` selection when it has
one. Running the command with both paths naming the configuration in force
recovers a deployment whose stopped processes left reservations behind, such as a
client host that was lost, without changing anything else.

A private token rotation keeps the same configuration files and deployment
identity. Stop all four services, replace the token in `.env` or the referenced
Secret, and recreate all four together. The value must not end in a newline.
`HEARSAY_CONTROL_TOKEN` must differ from public principal and source tokens.
Changes to a principal's configured credential or policy are security mutations;
use the authorization/invalidation lifecycle, not an uncoordinated credential
edit while readers serve.

## Checking a deployment

```sh
docker compose ps -a                                   # migrate exited 0; four services healthy
curl -s 127.0.0.1:8081/readyz                       # each source's own status
curl -s 127.0.0.1:8080/readyz
curl -s -X POST 127.0.0.1:8080/v1/get_bundle \
  -H 'Hearsay-Principal: operator' -H "Authorization: Bearer $HEARSAY_OPERATOR_TOKEN" \
  -d '{"scope":"team"}'
```

Load the token from your env file into the shell first (for example,
`set -a; . ./.env; set +a`). `operator` and `team` are the example
configuration's. Use a principal and a scope of your own.

## The claude-sbx provider on a host

The `claude-sbx` provider needs Hearsay's processes to run directly on a host,
not in a container. Each model call is a Docker Sandbox started with that
host's `sbx` and the owner's stored Claude Code login, which a container or a
service account does not have. A host-run deployment runs the four service
subcommands (`api`, `connectors`, `distiller`, `assert-worker`) as processes,
runs `hearsay migrate up` as a job before them, and uses a pgvector Postgres on
a direct, non-pooled endpoint. The API can also join the owner's tailnet itself
with `--tailnet` (`HEARSAY_API_TAILNET`).

Provision a retained local directory owned by the account running connectors,
with mode 0700. Set shared `HEARSAY_CONFIG`, `HEARSAY_DATABASE_URL`,
`HEARSAY_DEPLOYMENT=team`, `HEARSAY_CONTROL_URL=http://127.0.0.1:8084` and
`HEARSAY_CONTROL_TOKEN` in every service's protected environment, plus its ordinary
source/model credentials. Run migrations once before the services:

```sh
hearsay migrate up
hearsay connectors --data-dir /var/lib/hearsay/inbox --data-retained
```

Start the other commands in separate terminals or under a process supervisor
using the same environment and configuration:

```sh
hearsay distiller
hearsay assert-worker
hearsay api
```

Only the first command gets a data directory. Keep port 8084 on loopback, with
public HTTP routed through TLS as above. For a single-process development run,
stop all four commands first and use `hearsay all` with that same retained owner
directory and `--data-retained`; it shares one owner/coordinator in process and
performs its documented development migrations. Never run it alongside the four
service processes. Retained recovery and rollback rules apply to host runs too.

This project ships no units or other files for running Hearsay that way. The
lab deploys Hearsay from the Apiary repository.

## Kubernetes with Helm

The chart is [`deploy/helm/hearsay/`](../deploy/helm/hearsay/). It is not
published to a chart repository: install it from a checkout of the release you
are deploying. [`values.yaml`](../deploy/helm/hearsay/values.yaml) documents
every value.

It deploys the Compose shape, minus Postgres. `<name>` below is
`<release>-hearsay`, or just the release name if it already contains
`hearsay`:

| Object | What it is |
|---|---|
| Job `<name>-migrate` | `hearsay migrate up`, a pre-install and pre-upgrade hook. |
| Deployment and Service `<name>-connectors` | `hearsay connectors`, port 8081: `/hooks/<source id>`, `/healthz`, `/readyz`. |
| Deployment `<name>-distiller` | `hearsay distiller`, port 8082, probes only. No Service. |
| Deployment `<name>-assert-worker` | `hearsay assert-worker`, port 8083, probes only. No Service. |
| Deployment and Service `<name>-api` | `hearsay api`, port 8080: `/v1/<call>`, `/mcp`, `/discord/<source id>/interactions`, `/healthz`, `/readyz`. |
| Service `<name>-control` | Private ClusterIP on 8084; no Ingress route. Discovery includes the owner while it initializes. |
| PVC `<name>-inbox` | Retained block storage, mounted only by connectors. Omitted when `inbox.existingClaim` is set. |
| NetworkPolicy `<name>-control` | Allows port 8084 only from this release's pods in the namespace; requires an enforcing CNI. |
| ConfigMap `<name>-config` | The configuration, unless it comes from `config.volume`. |
| Ingress `<name>` | Optional, off by default. |

Every service's pod has a startup and a liveness probe on `/healthz` and a
readiness probe on `/readyz`. The Services are `ClusterIP`. The pods run as `nobody` with
a read-only root filesystem, no privilege escalation, no capabilities and the
`RuntimeDefault` seccomp profile. They get no service account token, because
Hearsay never calls the Kubernetes API, and no service-link variables, which
would otherwise put `<SERVICE>_PORT` variables starting with `HEARSAY_` into a
release named `hearsay`.

### What you supply

The chart requires `image.tag`, `database.existingSecret`, one configuration
form, `control.deployment` and `control.existingSecret`. It never takes a secret as a
value and renders no Secret. Every credential is a reference to a Secret you
create first.

1. **Postgres** 16 or later with pgvector, reachable from the
   cluster: a managed database, or one your Postgres operator runs. The chart
   runs no database. Its migration hook runs before any other object in the
   release exists, so a database in the same release would not be there for it
   yet.
2. **The database URL**, in a Secret:

   ```sh
   kubectl create secret generic hearsay-database \
     --from-literal=HEARSAY_DATABASE_URL='postgres://hearsay:<password>@db.internal:5432/hearsay?sslmode=require'
   ```

   `database.key` names the key if it is not `HEARSAY_DATABASE_URL`. The
   migration job reads this and nothing else.
3. **Everything else the services read** ([The env file](#the-env-file) lists
   it): the API tokens, the model key and the source credentials. The
   simplest form is one Secret from the env file `hearsay init` wrote, plus
   `ANTHROPIC_API_KEY`:

   ```sh
   kubectl create secret generic hearsay-env --from-env-file=hearsay.env
   ```

   `kubectl` takes every value literally. Remove the single quotes around
   `HEARSAY_DRIVE_CREDENTIALS` first, or they become part of the key.
4. **A values file**:

   ```yaml
   image:
     tag: <published-tag>
   database:
     existingSecret: hearsay-database
   existingSecrets: [hearsay-env]
   control:
     deployment: team
     existingSecret: hearsay-control
   inbox:
     storageClassName: retained-block
   ```

Create the control Secret and select retained storage as described in
[Retained inbox and private control](#retained-inbox-and-private-control), then
validate the configuration, as for Compose, and install:

```sh
helm install hearsay deploy/helm/hearsay -f values.yaml \
  --set-file config.hearsayYaml=config/hearsay.yaml --wait
```

The values that decide where credentials go:

| Value | What it does |
|---|---|
| `existingSecrets` | Secrets every service reads whole (`envFrom`): each key becomes a variable of that name. |
| `secretEnv` | Single keys: `VARIABLE: {secret: <name>, key: <key>}`. |
| `env` | Plain values that are not secret, such as `HEARSAY_LOG_LEVEL`. |
| `connectors.*`, `distiller.*`, `assertWorker.*`, `api.*` | Each takes its own `existingSecrets`, `secretEnv` and `env`, added to the shared ones. |

Every service gets the shared ones, as every Compose service gets all of
`.env`. To keep a credential away from the services that do not read it, put it
under the service that does, using the "Read by" column of the env table. For
example, the GitHub webhook secret goes under `connectors.secretEnv`. The chart
sets `HEARSAY_CONFIG`, `HEARSAY_DATABASE_URL` and the listen addresses itself,
and refuses them in any of these.

### Retained inbox and private control

Create a private credential separately from public tokens:

```sh
umask 077
openssl rand -hex 32 | tr -d '\n' > control-token
kubectl create secret generic hearsay-control --from-file=HEARSAY_CONTROL_TOKEN=control-token
rm control-token
```

Keep the `tr`. `--from-file` stores the file's exact bytes, and every service
uses the credential exactly as stored. A trailing newline cannot be sent in the
clients' Authorization header, so the API and workers would not start. To
replace it, delete the Secret while all four services are stopped and run the
same commands.

Set these values alongside the existing database/configuration settings:

```yaml
control:
  deployment: team
  existingSecret: hearsay-control
inbox:
  size: 4Gi
  accessMode: ReadWriteOncePod
  storageClassName: retained-block
```

Choose a CSI block storage class that honors fsync, reliable exclusive locks and
retained volume recovery. Configure its PV reclaim policy as `Retain`; the chart's
`helm.sh/resource-policy: keep` preserves its PVC on uninstall but does not change
the storage class/PV reclaim policy. Keep the release name stable. After uninstall,
reattach that exact claim with `inbox.existingClaim`; do not create a blank claim
with a similar name. Backup/restore must preserve the existing deployment identity.

`ReadWriteOncePod` requires a supporting CSI driver and excludes any other pod.
`ReadWriteOnce` is allowed for providers without that capability, with the same
single owner, Recreate and local file lock; it does not itself exclude two pods
on the same node. RWX and network filesystems are unsupported. No `emptyDir`
inbox form exists. The `/tmp` emptyDir holds temporary files only.

The pod uses uid/gid/fsGroup 65534. An unprivileged init container creates the
0700 `inbox/` subdirectory inside the writable volume and preserves mode 0600 on
an existing database after fsGroup handling. The main container's root remains
read-only. API and workers cannot request extra volume mounts; source mounts on
connectors must be read-only and separate from the inbox.

Private control is fixed to a separate ClusterIP on port 8084. The chart supplies
role, URL, deployment, data path and Secret references explicitly and refuses
those variables in `env`/`secretEnv`. Shared `existingSecrets` cannot override
explicit environment entries. Use an enforcing NetworkPolicy CNI and no broader
additive policy that permits untrusted traffic to port 8084. For traffic crossing
an untrusted network, use an encrypted private tunnel/TLS proxy. Never expose
this Service through an Ingress, LoadBalancer, NodePort or public reverse proxy.

### Jev

The distiller and the assertion worker decide outcomes, topics and stances
from Jev's yes/no answers, and require it: the configuration's
`llm.judgments` names the model, and `HEARSAY_JEV_API_KEY` (or the configured
`api_key_env`) is supplied to those two services alone. Either refuses to start
without them. A Jev call that fails after its retries fails the job, which the
queue retries. Worker `/readyz` is 503 after a failed last judgment until a
successful judgment. Routine probes read local initialization, private
storage/control and last-known processing status without querying Postgres.
Startup validates the schema; deliberate `hearsay diagnose database` checks may
wake Postgres. The `judgments` object reports `healthy`,
`last_failure`, `observations`, `attempts` and `failures`. Health endpoints
remain unauthenticated and report no source text. Bundle and search,
authorization, standing, command and gesture application and deletion never
call Jev. See [configuration](config.md#jev-llmjudgments).

For Helm, reference an existing Secret in each worker (the chart creates none):

```yaml
distiller:
  secretEnv:
    HEARSAY_JEV_API_KEY: {secret: hearsay-jev, key: api-key}
assertWorker:
  secretEnv:
    HEARSAY_JEV_API_KEY: {secret: hearsay-jev, key: api-key}
```

### Configuration

Set exactly one of:

| Value | Form |
|---|---|
| `config.hearsayYaml` | The single file, usually `--set-file config.hearsayYaml=hearsay.yaml`. Rendered into the ConfigMap. |
| `config.files` | The directory form, as a map from path to contents (`sources/github.yaml: \|` …). Rendered into the ConfigMap and mounted with each file at its path. A ConfigMap key cannot hold a slash, so `sources/github.yaml` is stored under the key `sources.github.yaml`. |
| `config.volume` | Any volume source, such as `configMap: {name: team-config}` for a ConfigMap you manage, or a PersistentVolumeClaim. |

Whichever it is, it is mounted read-only at `/etc/hearsay`. Keep secrets out of
it, for the same reason as with Compose. The `claude-sbx` provider is not
available in the chart either (see [Configuration](#configuration) above): the
pods have no `sbx` and no stored login.

### Migrations

The hook Job runs `hearsay migrate up` from the image being deployed. It runs
before `helm install` creates the services and before `helm upgrade` changes
anything. Helm waits for it, and if it fails the install or upgrade fails with
nothing rolled. The services check the schema at startup, as they do under
Compose, and no service migrates for itself.

The Job is kept after it succeeds, so its log can be read, and deleted when the
next install or upgrade creates a new one:

```sh
kubectl logs job/hearsay-migrate
kubectl exec deploy/hearsay-api -- hearsay migrate status
```

Helm waits for the hook for `--timeout` (5 minutes by default), and the Job
gives up after `migrate.activeDeadlineSeconds` (600). Raise both for a release
whose notes warn of a long migration. `migrate.enabled=false` leaves migrating
to you. `helm rollback` runs no hook: the old image runs against the newer
schema, which expand and contract allows, as with a Compose rollback.

### Upgrading and changing configuration

Use the same maintenance and compatibility requirements as [Upgrading](#upgrading).
`Recreate` excludes overlap within one Deployment; it cannot coordinate different
Deployments or another Helm release. Disable public routes and pause producers
before stopping all four. With release `hearsay`, no custom name override and
namespace selected in the current kubectl context:

```sh
kubectl scale deploy/hearsay-api deploy/hearsay-distiller deploy/hearsay-assert-worker deploy/hearsay-connectors --replicas=0
kubectl wait --for=delete pod -l app.kubernetes.io/instance=hearsay --timeout=120s
helm upgrade hearsay deploy/helm/hearsay -f values.yaml \
  --set image.tag="<new-published-tag>" --set-file config.hearsayYaml=config/hearsay.yaml --wait --timeout 10m
kubectl exec deploy/hearsay-api -- hearsay window-status
```

Take the stopped-owner PVC snapshot before `helm upgrade`. Update `image.digest`
with the tag if pinned. The hook migrates separately before matching service
pods start. An upgrade restores the configured single replicas after the manual
scale to zero. If pod deletion times out, resolve it before continuing; do not
force another owner onto the claim or delete the volume to unblock attachment.

Keep `control.deployment`, release/claim names and configuration unchanged for
replacement. Config checksums and digest annotations detect a requested restart;
they do not move the retained inbox. An upgrade that changes `config.hearsayYaml`,
`config.files` or what `config.volume` holds runs `hearsay reconfigure` as a
pre-upgrade hook ([Changing configuration](#changing-configuration)). Keep a copy
of the configuration in force, scale all four Deployments to zero as above, then
name the copy for that one upgrade:

```sh
kubectl create configmap hearsay-config-previous \
  --from-file=hearsay.yaml=config.previous/hearsay.yaml
helm upgrade hearsay deploy/helm/hearsay -f values.yaml \
  --set-file config.hearsayYaml=config/hearsay.yaml \
  --set reconfigure.previousConfig.configMap.name=hearsay-config-previous \
  --wait --timeout 10m
kubectl logs job/hearsay-reconfigure
kubectl exec deploy/hearsay-api -- hearsay window-status
```

A copy of the directory form needs its files at their paths, which a ConfigMap
gives through `items`: set `reconfigure.previousConfig` to the volume source the
Deployments mounted. The Job mounts the inbox claim and fails, leaving the release
as it was, while an owner still holds it or the move is refused. Leave
`reconfigure.previousConfig` out of the next upgrade. With an external
`config.volume`, put the next configuration under a new name and point the value
at it, so the previous one stays readable.

A Secret change does not recreate pods. Stop all four, replace the Secret and
restart through the sequence above. `kubectl rollout restart` alone does not
coordinate the pipeline. An automatic `helm rollback` or `--atomic` recovery
cannot decide whether an earlier binary understands pending receipts, local
state or forward migrations; use [Drain and rollback](#drain-and-rollback).

### Ingress and TLS

With `ingress.enabled=true` the chart renders one Ingress for `ingress.host`.
It routes `/hooks` to the connectors and `/v1`, `/mcp` and `/discord` to the
API, as the Caddy example does. The health endpoints stay inside the cluster.

TLS is on by default. `ingress.tls.secretName` is required, and names an
existing TLS Secret or the one cert-manager writes for an issuer you name in
`ingress.annotations`. Set `ingress.tls.enabled=false` only when something in
front of the controller terminates TLS: bearer tokens cross this hop. The
requirements on the proxy still hold. It must pass headers and bodies through
unchanged, and allow at least 30 seconds for a response. With ingress-nginx,
the default 60-second `proxy-read-timeout` is enough.

Without the Ingress, the API and the webhooks are reachable only inside the
cluster, at `http://hearsay-api:8080` and `http://hearsay-connectors:8081`.
The webhook sources in [Webhook ingress](#webhook-ingress) need a public HTTPS
URL, so put whatever ingress you use in front of the connectors' Service.

### Replicas

All four replica counts must equal one. The chart rejects zero or multiple
replicas and supplies `Recreate` for each Deployment. For maintenance, scale
live Deployments to zero with kubectl after disabling producers and public reads;
keep the declared Helm values at one. `connectors.sources` selects hosted source
ids, but the chart does not create extra source shards.

A connectors pod whose `/readyz` fails, because a source reports itself
failed, leaves its Service's endpoints until the source recovers. While it is
out, no webhook reaches that pod, for any source. `kubectl get pods` shows it
0/1, and its `/readyz` names the source.

To mount an Obsidian vault into the connectors, use `connectors.extraVolumes`
and `connectors.extraVolumeMounts`, read-only at the source's `settings.root`.

### Checking a Kubernetes deployment

```sh
kubectl get pods,jobs -l app.kubernetes.io/instance=hearsay   # migrate complete; four pods 1/1
kubectl port-forward svc/hearsay-api 8080 &
curl -s -X POST 127.0.0.1:8080/v1/get_bundle \
  -H 'Hearsay-Principal: operator' -H "Authorization: Bearer $HEARSAY_OPERATOR_TOKEN" \
  -d '{"scope":"team"}'
```

## For contributors

`dagger check hearsay:helm-check` lints the chart and renders it with the
values files in `deploy/helm/ci/`, for install and upgrade. It holds the output
to the shape described here and checks that the chart refuses what it must.
It also lays each config form out the way the kubelet mounts a ConfigMap and
runs `hearsay config validate` on it. It needs no cluster.

`dagger check hearsay:control-credential-check` runs the credential commands in
[Retained inbox and private control](#retained-inbox-and-private-control) as
written, with `kubectl` rendering the Secret, and connects a real client to a
real owner with those exact bytes. It needs no cluster.

`dagger check hearsay:compose-check` validates
`deploy/compose` with Compose's own parser and holds it to the shape described
here. It also holds `hearsay.service` to its shape: a `Type=oneshot` unit with
`RemainAfterExit=yes`, started by `docker compose up -d --wait` and stopped by
a `docker compose down` that never passes `-v`/`--volumes`. It needs no Docker
daemon and no systemd. `dagger api call hearsay compose-smoke` runs
the stack for real, in a Docker daemon of its own, from the image built from the
working tree. It checks that the migration job succeeds, the four services
become healthy, only 8080 and 8081 are published, and an authenticated
`get_bundle` answers 200.

A service that reads a new environment variable adds it to
`deploy/compose/env.example` and to the env table in
[The env file](#the-env-file). A new listen address that the probes or Services
depend on belongs in the chart's reserved list in
`deploy/helm/hearsay/templates/_helpers.tpl`.

## Drain and rollback

A stopped owner with retained storage can resume pending work on a compatible
binary. Rollback to an immediate-Postgres ingestion binary has a stricter
precondition: every accepted event and required audit must already have a
confirmed committed or permitted terminal outcome. An empty PostgreSQL job
queue or an expired receipt does not prove this.

1. Pause every producer at its upstream source and disable all public routes,
   including API reads, hooks, MCP and direct internal callers. Keep all four
   services running so the current window can finish. Source polls/streams must
   have no new input during the drain. If that cannot be arranged, use a
   compatible retained-inbox rollback and keep the pending work.
2. Save status through the private client. In Compose:

   ```sh
   docker compose exec -T api hearsay window-status > drain.json
   jq '{state, failure, window, tasks, backlog, last_successful}' drain.json
   jq -e '.state == "complete" and (.failure // "") == "" and .backlog.pending == 0 and .backlog.retryable == 0 and .backlog.handoff == false and .backlog.reservations == 0' drain.json
   ```

   On Kubernetes use `kubectl exec deploy/hearsay-api -- hearsay window-status`.
   Repeat at the next scheduled boundary if needed. There is no force-complete
   command. Inspect blocked stages, retry times, source checkpoints/resyncs and
   authorization/deletion obligations; resolve their cause with the existing
   pipeline. A successful window also requires the registered security and
   projection participants. Never clear their durable state by hand.
3. Stop API, workers and connectors with the commands in [Upgrading](#upgrading).
   Confirm all old processes/pods are gone, and back up both stores. Keep
   producers paused throughout the stop. If input arrived after the observed
   drain, resume the same compatible pipeline and drain again.
4. Check the target binary's private protocol, receipt/outcome, inbox schema and
   PostgreSQL schema compatibility. Preserve forward migrations; `helm rollback`
   runs no migration hook. Do not run production `migrate down`. If the target
   cannot read retained state, use a forward repair unless the full drain and
   security completion above have been established and the release's migration
   compatibility permits retirement. Keep the retired inbox and receipts secured
   for their retention period; the immediate pipeline cannot answer local
   receipts. Do not route those lookups to another caller or claim an unknown
   receipt succeeded.
5. Select the verified compatible image (or Helm revision), then use the same
   stopped-pipeline replacement procedure. On Helm, after all four are stopped:

   ```sh
   helm rollback hearsay <compatible-revision> --wait --timeout 10m
   kubectl exec deploy/hearsay-api -- hearsay window-status
   ```

   Resume public traffic only after probes and recovery status establish that the
   selected services can perform their roles. Restoring an old backup over a
   newer accepted inbox is data loss, not rollback.

## Storage and recovery

The inbox holds acknowledged pending events, required audits, checkpoints,
receipt outcomes, fixed cutoffs, execution/commit reservations and security
obligations. These are durable operational data. Read/watch projections are
bounded, disposable data; losing them causes an authorized miss/catch-up, which
can wake Postgres. Postgres remains authoritative for L0/L1/L2/L3 knowledge.

The default logical inbox limit is 1 GiB, with 100,000 unresolved records and
1 MiB payloads. Helm provisions a 4 GiB claim by default; leave additional physical
space for bbolt pages and high-water growth. `inbox.maxBytes`, `maxPending`,
`maxPayload` and `outcomeRetention` configure Helm's owner. Compose can set the
corresponding `HEARSAY_INBOX_*` variables in `.env` ([configuration](config.md#durable-owner-and-private-clients)).

Resolved payloads/outcomes are eligible for pruning after seven days by default.
Pending/retryable work never expires. Minimal deduplication identity hashes remain
charged for the lifetime of the inbox. Unknown, foreign and expired receipt
lookups all return not-found; that answer does not establish a committed outcome.
Capacity, disk-full, failed sync, corruption and unavailable control cause explicit
refusal/backpressure. Never delete pending records, truncate the database, put it
on `/tmp`/emptyDir, or acknowledge through a direct Postgres bypass to restore
availability. Increase retained capacity or repair the underlying storage, then
restart the owner with the same identity/configuration.

For a Compose offline backup, first stop all four services and confirm they have
exited. Run from the Compose directory with `.env` selecting the same image:

```sh
mkdir -p backup
chmod 700 backup
docker compose run --rm --no-deps --user 0:0 --entrypoint tar connectors \
  -C /var/lib/hearsay -cpf - inbox > backup/inbox.tar
docker compose exec -T postgres pg_dump -U hearsay -Fc hearsay > backup/postgres.dump
cp -R config backup/config
cp .env backup/deployment.env
chmod -R go-rwx backup
```

Encrypt the backup and store it with restricted access; it contains pending
payloads, audits, credentials and security state. Include image digest, protocol,
configuration digest and deployment identity in its manifest. Keep the owner
stopped through the dump/snapshot so the pair describes one recovery point.
On Kubernetes, scale all four to zero and wait for deletion, then take the CSI
volume snapshot and PostgreSQL backup. Retain the PVC/PV and record the exact
claim, storage class and reclaim policy; do not uninstall merely to take a backup.

For Compose restore, with all service owners stopped, inspect the archive and
restore only into the intended deployment's retained volume:

```sh
docker compose run --rm --no-deps --user 0:0 --entrypoint tar connectors \
  -C /var/lib/hearsay -xpf - < backup/inbox.tar
```

Restore the matching configuration, deployment identity and supported image.
Keep original uid/gid 65534, directory 0700 and database 0600. Restore Postgres
from the paired backup only under its normal restore procedure; do not overwrite
a newer inbox or independently merge stores. Start through the separate migration
and replacement procedure, inspect receipt identities/window recovery, then
restore traffic. A PVC restore follows the same rules with `inbox.existingClaim`.

A restart/replacement with the original retained volume preserves acknowledged
work, cutoffs and checkpoints and excludes another owner. Interrupted windows
resume their recorded progress. An uncertain authoritative COMMIT or incomplete
handoff can require an intentional PostgreSQL recovery wake and execution-lease
wait; do not erase its reservations. Storage must honor fsync and file locks.

A lost or stale volume backup cannot recover acknowledged work accepted after
that backup, even if Postgres is intact. Stop acceptance and serving, preserve
remaining evidence and receipt identities, determine the lost acceptance range,
and reconcile each producer's history/checkpoint and required audits. Some
producers cannot replay. Report the resulting data loss explicitly. Creating a
blank inbox cannot establish that missing receipts committed, that security
obligations completed or that a recorded window is safe to resume. Do not restore
public access until authorization/deletion state has been reconciled safely.

## Freshness, status and intentional database wakes

The owner admits one aligned UTC window at :00, :15, :30 and :45. Its durable
cutoff separates that batch from later arrivals. Confirmed ingestion precedes
sources, authorization capture, distillation, assertion, authorization
reconciliation, housekeeping and projection publication. Overruns finish or
recover before another window; failures retain the cutoff. A completed content
generation establishes freshness only. Permission revocation and deletion remain
immediate fail-closed obligations and never wait for ordinary freshness.

Bundle/handle responses and watches expose completed generation time and age.
A late/failed window can make that age exceed 15 minutes. Demand misses may read
newer committed content without publishing it as a completed generation. Watches
wait on bounded local history; eviction, restart and out-of-history cursors use
safe authoritative catch-up. Required protected-response audits append durably
before the response and replay in admitted windows.

Use these database-free observations together:

```sh
docker compose exec -T api hearsay window-status
curl -fsS http://127.0.0.1:8080/readyz
curl -fsS http://127.0.0.1:8081/readyz
```

Window status reports pending depth/oldest age, retryable failures, logical bytes,
active cutoff/stage, task evidence, stage duration, overrun, retry time and last
successful generation/age. A handoff reports `ownership_commit_recovery` and
outstanding reservations. Durations in JSON are nanoseconds. Authenticated
`GET /v1/read-status` and `/v1/watch-status` expose cache/history bounds and hit,
miss and eviction counters. Probe bodies expose cumulative per-process database
operation, acquisition, connection and socket counters by wake reason. Snapshot
all four processes before/after a quiet interval after connection cleanup;
a single API process cannot establish quietness for the whole deployment.

Intentional Postgres wakes include startup schema validation, migrations,
quarter-hour processing/recovery, cold authorized reads, watch catch-up,
synchronous mutations/commands and deliberate `hearsay diagnose database`.
Warm authorized cache hits, retained idle watches, receipt lookup, acceptance
and routine probes should perform no Postgres operations. Pools retain zero
minimum idle connections with a 30-second expiry target and a cleanup cadence;
measure actual socket closure rather than assuming the setting proves it.
These local observations do not establish live Neon suspension, billing reduction
or a savings percentage. [Measuring when Hearsay uses Postgres](quiet-postgres.md)
compares a quiet interval across the processes and correlates it with a Neon
compute's suspensions under its actual autosuspend timeout.
