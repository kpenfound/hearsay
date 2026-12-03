# Hearsay configuration

What Hearsay ingests, what a scope is, who people are, who may decide things,
and which model answers each tier. It is a directory of YAML applied like GitOps
— checked in, reviewed, deployed — or a single file that says the same thing,
for a team that does not need six directories yet.

This document is the schema. [design.md](design.md#configuration) is what it is
for, and `internal/config` is the loader that reads it.

## The two forms

```
config/                     config/hearsay.yaml
  sources/*.yaml
  scopes/*.yaml       or    (one file with a
  principals/*.yaml          sources:, scopes:, principals:,
  code/*.yaml                code:, authority: and llm: key)
  authority/*.yaml
  llm/*.yaml
```

They are the same configuration. The single file's `sources:` list is what the
files in `sources/` hold between them, and so on for the rest: expanding one
form into the other is moving lists between files, and nothing else changes —
not a default, not a rule, not an id. `llm:` is the one that is a mapping rather
than a list, because there is one of it and its tiers are named.

Start with the single file. Split it when a directory of it gets long enough
that two people editing it collide, which is the only thing the split buys.

Point Hearsay at either:

```sh
hearsay api --config ./config             # a directory
hearsay api --config ./hearsay.yaml       # a single file
hearsay config validate ./config          # check it without starting anything
HEARSAY_CONFIG=./config hearsay all       # the flag also reads the environment
```

A directory holding a `hearsay.yaml` and none of the configuration directories is the
single-file form; pointing `--config` at the directory finds the file. The file
may also be named `hearsay.yml`. Two things about such a directory are errors
rather than a guess: holding both forms, because nothing says which of the two a
source came from; and holding both `hearsay.yaml` and `hearsay.yml`, because
only one of them would be read and the other would go missing in silence.

**Rules that apply to every file:**

- A file in one of the five list directories holds one object or a list of
  them, so a team can keep a file per source or one file for all of them. A
  file in `llm/` holds the mapping that is under the single file's `llm:` key.
  A file that holds several YAML documents separated by `---` is an error; use
  a list.
- Unknown fields are an error, not a warning. A misspelled key that is ignored
  in silence is the failure this format exists to avoid.
- Files that are not `.yaml` or `.yml` are ignored, so a README belongs in a
  configuration repository. A directory that is not one of the six is an
  error, and so is a subdirectory inside one of them: reading none of it
  silently is how configuration goes missing.
- An empty file is an error. It is either a half-finished edit or a file
  somebody meant to delete.

## Starting with `hearsay init`

`hearsay init` writes the single file for a team on GitHub, Discord, Slack
and Google Drive, and a separate env file for the secrets it names. It needs no database,
and what it writes passes `hearsay config validate`.

```sh
hearsay init                          # asks, on a terminal
hearsay init --no-input --operator kyle --operator-github kpenfound \
  --github-repo acme/api,acme/infra \
  --discord-guild 824100000000000000 --discord-channel 824100000000000001 \
  --drive-folder 1AbCdEfGhIjKlMnOpQrStUvWxYz
```

Every question has a flag, and answering it at the prompt is the same as
passing the flag: a list is comma-separated or the flag repeated, and an empty
answer skips a source. Without a terminal, or with `--no-input`, nothing is
asked and what no flag gives is skipped.

| Flag | Question |
|---|---|
| `--operator` | Your principal id. Required. |
| `--operator-name` | Your name. |
| `--github-repo` | The repositories, `owner/name`. None skips GitHub. |
| `--operator-github` | Your GitHub login. |
| `--discord-guild` | The Discord server's id. None skips Discord. |
| `--discord-channel` | The parent channels to ingest, by id. Required with a guild. |
| `--operator-discord` | Your Discord user id. |
| `--slack-workspace` | The Slack workspace id (`T…`). Empty skips Slack. |
| `--slack-channel` | Public channel ids (`C…`). Required with a workspace. |
| `--operator-slack` | Your Slack user id (optional). |
| `--drive-folder` | The Drive folders to ingest, by id. None skips Drive. |
| `--operator-email` | The Google account Drive shares with you. |

It writes `hearsay.yaml` (`--out`) and `hearsay.env` (`--env-file`), and
refuses if either exists, writing neither, unless `--force` is given. The
configuration holds:

- a source per service, with the ids `github`, `discord`, `slack` and `drive`, its
  containers and its secrets named `HEARSAY_GITHUB_TOKEN`,
  `HEARSAY_GITHUB_WEBHOOK_SECRET`, `HEARSAY_DISCORD_TOKEN` and
  `HEARSAY_DRIVE_CREDENTIALS`, `HEARSAY_SLACK_APP_TOKEN` and
  `HEARSAY_SLACK_BOT_TOKEN`;
- a scope per repository, named after it (`owner-name` where two share a
  name), whose tracker is the repository and whose entity is its
  `code:owner/name` project, taking all of Discord, Slack and Drive; without GitHub,
  one scope `team` over every source;
- a human principal for you, and one per person GitHub names, each with a
  `token_env`;
- the built-in authority default and the shipped `llm:` tiers, written out, so
  the file says what applies.

**Who is on the team** is read from the sources, with credentials init takes
from the same variables the configuration names, and writes nowhere:

- `HEARSAY_GITHUB_TOKEN` set, every collaborator of the repositories, bots
  aside, becomes a principal: the login, lowercased, is the id, and the login
  and node id are the GitHub identity. Unset, you are the only principal.
- `HEARSAY_DISCORD_TOKEN` set as well, a collaborator whose GitHub profile
  links a Discord account (`https://discord.com/users/<id>`) that is a member
  of the guild gets that Discord identity. Discord shows a bot no email and no
  linked accounts, so this is the one match the sources give; a Discord name
  that equals a GitHub login is not one.
- `HEARSAY_DRIVE_CREDENTIALS` set as well, a collaborator whose public GitHub
  email is an address a configured folder is shared with gets that Drive
  identity.
- `HEARSAY_SLACK_BOT_TOKEN` set, init verifies the named channels are public
  and reads workspace users. With `users:read` and `users:read.email`, it adds
  a Slack user id only when one account email equals one seeded principal email.
  A missing email or duplicate on either side makes no match.
- An account two collaborators claim is written on neither, and init says so.
  What you say about your own accounts is written as you said it.

What is left out is mapped after the first ingest: `hearsay identities list`
(below, under `principals/`) names the identities no principal claims.

A collaborator whose login is the id you chose for yourself is refused rather
than assumed to be you: give that login as `--operator-github` if it is yours.

**The env file** is mode 0600. It holds a random 256-bit API token for every
principal written, and an empty entry, with a line on where to get it, for
every source credential and for `ANTHROPIC_API_KEY`. Fill those in before
starting Hearsay; the file is `KEY=value` lines, for a shell's
`set -a; . ./hearsay.env` or a compose file's `env_file`. Keep it out of the
configuration repository.

## When configuration is read

**At startup, once.** Every process reads it, validates it and either starts or
refuses. Nothing polls, nothing watches, and there is no reload signal. A
configuration change is a deploy: change the repository, let
`hearsay config validate` gate the merge, stop the processes, move the retained
inbox with `hearsay reconfigure` and start them
([Changing configuration](deploy.md#changing-configuration)).

Every process logs `configuration loaded` at startup with a `config_digest`,
which `hearsay config validate` prints too. Two processes reporting the same
digest are running the same configuration; a process whose digest is not the one
in the configuration repository has not been rolled yet. That is how "restart to
reload" is checkable rather than assumed.

## `sources/`

One entry per configured *source instance*: not a vendor, but one account, one
workspace, one drive. `github-oss` and `github-acme` are two sources served by
one connector type. The id goes into every event the source produces and is not
renamed afterwards ([connector contract](connector-contract.md#source-ids)).

```yaml
- id: github                 # required; 1-64 bytes, lowercase, digits, - and _
  type: github               # required; selects the connector
  containers:                # required; the ingest allowlist, default deny
    - acme/api
    - acme/infra
  refresh: 2m                # optional; poll cadence or stream retry base
  read_only: false           # optional; true: Hearsay never writes to it
  settings:                  # optional; the connector's own configuration
    since: 2026-01-01
  secrets:                   # optional; names of environment variables
    token: HEARSAY_GITHUB_TOKEN
    webhook_secret: HEARSAY_GITHUB_WEBHOOK_SECRET
```

| Field | Meaning |
|---|---|
| `id` | The source id. It appears in every event id, so it is chosen once. |
| `type` | The connector type: `github`, `discord`, `slack`, `drive`, `obsidian`, `tracker`, `agent`, `work`, or a third party's registered type. |
| `containers` | The repositories, channels or folders this source may ingest, **by native id** — a repository full name, a channel id, a folder id, never a display name. This is control point 1 of [access control](design.md#access-control): default deny, so a container that is not listed is not ingested. `*` widens it to everything the credentials can see, and must then be the only entry. |
| `refresh` | A duration (`30s`, `5m`, `1h`). The poll interval and base retry interval for a stream. Ignored by a connector that only receives pushes; the runtime applies its own floor and jitter — never more often than every 30 seconds, and each tick up to a tenth of the interval later than it is due. Without it, polls run every five minutes and failed streams retry from a 30-second base. |
| `read_only` | `true` or `false`, default `false`; nothing else is a boolean here, so `yes` is an error. `true` means Hearsay never writes to the source and its credentials need no write access: it is ingested in full, but its reactions are not gestures, its `/hearsay` comments are ordinary content that is distilled, and Hearsay registers no command, answers none and sends no reply. People on it give feedback through `hearsay gestures` and `hearsay topics`. Switching a source to read-only leaves gestures and merges it already made in force; undo them with the CLI. |
| `settings` | Opaque to Hearsay and passed to the connector, which rejects a field it does not have. What belongs here is documented by the connector. |
| `secrets` | A map from the name the connector asks for to **the name of an environment variable**. A value that is not an environment variable name is an error, because a configuration repository is checked in and a token pasted here would be too. |

The source id `hearsay` is reserved for Hearsay's own audit and assertion
events. It is not available to configured sources.

### GitHub source

```yaml
sources:
  - id: github
    type: github
    containers: [acme/api]        # repositories by full name; `*` is refused
    settings:
      since: 2026-01-01           # optional; backfill what changed on or after it
      # api_url: https://ghe.example/api/v3   # optional; GitHub Enterprise Server
    secrets:
      token: HEARSAY_GITHUB_TOKEN
      webhook_secret: HEARSAY_GITHUB_WEBHOOK_SECRET
```

The token reads each repository and **writes issue and pull request
comments**. A fine-grained token or a GitHub App installation needs read
access to Metadata and Contents, and read and write access to Issues and Pull
requests; a classic token needs `repo` (`public_repo` for public repositories
only). Configure the repository's webhook to deliver to the connectors
service's `/hooks/<source id>`, as `application/json`, with the webhook
secret, for the events issues, issue_comment, pull_request,
pull_request_review, pull_request_review_comment, push, repository and
sub_issues.

A person corrects L2 from an issue or a pull request with a comment whose
first line is a command:

- `/hearsay ratify` ratifies every live stance drawn from the issue or pull
  request.
- `/hearsay demote` demotes them: they are served as contested until a person
  ratifies them or a newer stance supersedes them.
- `/hearsay pin` pins the issue or pull request as an anchor in its scope.
- `/hearsay merge <topic-id> <topic-id>` merges the first topic into the
  second. It takes the ids `hearsay topics list` prints, not names, and the
  person has to be able to read both topics.

The commenter's GitHub account has to be one of a configured human's
`identities`, and the scope's `ratified_by.principals` has to name that human.
The assertion worker runs each command once, as it was written, and answers it
with one reply comment saying what it did and how to undo it, or why it did
nothing. It needs the token of every GitHub source that is not `read_only` in
its environment for that, and a token that is not set stops it starting. Deleting the command comment undoes
the command and revises the reply to say so; an undo of a merge that a later
topic operation builds on is refused, and the reply says which operation to
undo first. Editing a command comment runs nothing. Hearsay posts nothing else
to GitHub. Command comments and Hearsay's replies are recorded in L0 but never
distilled into the issue's or pull request's document.

With `read_only: true`, none of that happens and the token needs no write
access: a fine-grained token or an App installation with read access to
Metadata, Contents, Issues and Pull requests is enough. A classic token has no
read-only scope for private repositories; one with no scope reads public
repositories. A `/hearsay` comment is an ordinary comment, distilled with the
rest of the issue or pull request, and the assertion worker neither runs it
nor needs the source's token.

### Discord source

Install the bot in the guild with **View Channel**, **Read Message History**,
and access to each channel and thread it should ingest. Enable the privileged
**Message Content** intent in the Discord developer portal; without it Discord
sends empty message text. `intents` is the Gateway bitset. The default includes
GUILDS, GUILD_MESSAGES, GUILD_MESSAGE_REACTIONS, and MESSAGE_CONTENT.

```yaml
sources:
  - id: team-chat
    type: discord
    containers: ["824100000000000001"] # parent channel ids, including their threads
    settings:
      guild: "824100000000000000"
      intents: 34305
      # ratify_emoji: "✅" # optional; reaction that ratifies stances
      # demote_emoji: "👎" # optional; reaction that demotes stances
      # api_url: https://discord.com/api/v10 # optional; localhost for fixtures
      # application_id: "824100000000000009" # optional, with public_key: slash commands
      # public_key: "<the application's hex public key>"
    secrets:
      token: HEARSAY_DISCORD_BOT_TOKEN
```

The optional `ratify_emoji` and `demote_emoji` settings select the reactions
the assertion worker treats as human gestures. They default to ✅ and 👎.
Use a Unicode emoji string or a custom Discord emoji's numeric id, as the
Gateway reports it. The two values must be distinct and have no surrounding
whitespace. Other reactions have no effect. A mapped, authorized reaction
applies to the live stances drawn from the containing thread or burst;
removing it undoes that gesture. Hearsay sends no reaction reply.

`application_id` and `public_key`, set together, turn on `/hearsay pin` and
`/hearsay merge`. Both values are in the application's page of the developer
portal. Invite the bot with the `applications.commands` scope as well as
`bot`, and set the application's Interactions Endpoint URL to the API's
`https://<api host>/discord/<source id>/interactions`. `hearsay api` (and
`hearsay all`) then needs the bot token too, and uses it only to register the
two commands in the guild at startup. It verifies each interaction with the
public key, and answers only the person who ran the command, ephemerally:

- `/hearsay pin`, run in a thread, pins the thread's distilled document as an
  anchor in its scope.
- `/hearsay merge from:<topic> into:<topic>` merges one topic into another.
  Discord offers both topics as the person types, and only topics they may
  read.

The person's Discord account has to be one of a configured human's
`identities`, and the scope's `ratified_by.principals` has to name that human.
Otherwise the answer says why nothing happened. A command run in a channel the
source does not ingest is refused. Each command is recorded in L0 as a
`command` event and is never distilled.

With `read_only: true`, reactions are ingested but are not gestures, and the
API registers no command and answers no interaction for the source even if
`application_id` and `public_key` are set, and does not need its bot token.
Invite the bot with the `bot` scope alone, with View Channel and Read Message
History; it needs no `applications.commands` scope, no Send Messages
permission and no Interactions Endpoint URL.

Run `hearsay connectors --config ./hearsay.yaml`. `/readyz` reports the
connection state, last event time, retries, and allowlist drops. A bot token
or intent rejected by the Gateway reports failed health. The Gateway session
is resumed after a connection break within the process. REST backfill walks each
allowlisted parent channel and its active, public archived, and private archived
threads, one bounded page at a time. The runtime stores its cursor in Postgres;
an interrupted walk resumes after restart. Discord REST returns the current
revision of messages, including edits, but does not list deleted messages.
Gateway delete dispatches provide tombstones while the bot is connected.

A new Gateway session requests a durable walk of each allowlisted channel to
fill messages missed while the process was down, even when the initial backfill
already finished. A channel visibility update requests the same walk before
its Gateway sequence is acknowledged. At startup, the runtime also checks
channels whose current L0 artifacts are still public and requests a walk if
Discord reports them private. The walk re-emits messages with a new
permission revision and the current ACL. `/readyz` reports backfill and re-sync
failures; a REST error or 429 retries the same page. Keep the bot's View Channel,
Read Message History, and private-thread access after changing a channel's
visibility, or the re-sync cannot read the artifacts it must re-emit.

### Slack source

A Slack source is one workspace, read over Socket Mode: the connectors service
dials Slack, so it needs no public URL. Configure **public channels** by id. If one becomes private or archived,
its previously ingested content is re-synced under a restricted channel ACL.
Direct messages and Slack Connect channels shared with another organisation
are refused, and so is `*`.

```yaml
sources:
  - id: slack
    type: slack
    containers: [C0123ABCD, C0456EFGH]  # public channel ids, never names
    settings:
      team: T0123ABCD                   # the workspace id
      # api_url: https://slack.com/api  # optional; localhost for fixtures
      # ratify_emoji: white_check_mark   # optional; defaults shown
      # demote_emoji: "-1"
    secrets:
      app_token: HEARSAY_SLACK_APP_TOKEN  # xapp-…, scope connections:write
      bot_token: HEARSAY_SLACK_BOT_TOKEN  # xoxb-…
```

Create the app at https://api.slack.com/apps from the manifest in the
`internal/connector/slack` package comment. It turns on Socket Mode,
subscribes the bot to `message.channels`, `reaction_added`,
`reaction_removed`, `channel_archive`, `channel_unarchive` and
`channel_deleted`. The bot scopes are `channels:history`, `channels:read`,
`reactions:read`, `users:read` and `users:read.email`, all read-only. Enable
Interactivity and Slash Commands for `/hearsay` in the app manifest; both
arrive on the Socket Mode connection and need no public request URL. The user
scopes let `hearsay init` match identities by email; the stream does not
require them. Under Basic Information,
generate an app-level token with the `connections:write` scope; that is
`app_token`. Install the app to the workspace; its Bot User OAuth Token is
`bot_token`. Then invite the app (`/invite @Hearsay`) into every channel
`containers` names, because Slack sends an app nothing from a channel it is not
in. A channel id is the last part of the channel's link, and the workspace id is
in the workspace's settings or in any `app.slack.com/client/T…` URL.

A `D…` (direct message) or `G…` (private channel or group DM) id fails at
startup. Private channels created since 2021 have `C…` ids too, so on every
connection the connector reads each channel with `conversations.info`: a
direct-message or Slack Connect channel stops the source with failed
health. A private or archived channel triggers a durable ACL re-sync of its
prior content; the app may lose access to new messages there. A channel the
app is not in is reported as degraded health and checked again on the next
connection. Messages from any other workspace are dropped.

Messages, thread replies, edits, deletions and reactions are ingested. A thread
reply's conversation is the message it answers, so a thread is distilled as a
`chat_thread` of that message and its replies, and a message is also part of its
channel's 30-minute conversation. Configured reactions ratify or demote the
containing thread or burst; removing one undoes its gesture. Reactions receive
no reply. `/hearsay merge <from topic id> <into topic id>` and `/hearsay pin
<thread message link>` are answered only to their invoker through Slack's
`response_url`. Slack's standard slash-command payload has no thread target,
so give `pin` a message link; clients that include `thread_ts` may omit it.
No channel message is posted. With `read_only: true`, reactions remain L0
observations and slash commands receive no answer.

Run `hearsay connectors --config ./hearsay.yaml`. `/readyz` reports the socket:
`connecting`, `connected`, `reconnecting` after a break, or failed with the
reason. The connector opens a new connection itself when Slack asks it to
refresh one, and the runtime reconnects one that breaks, with backoff. Slack
delivers again an event whose acknowledgement it did not get, and an event is
acknowledged only once it is in L0. History backfill reads `conversations.history` and `conversations.replies`
one cursor-paginated page at a time, including thread roots and replies. The
runtime persists its cursor in Postgres so an interrupted walk resumes. Channel
archive and visibility changes also request durable ACL re-syncs of prior L0
content; a Slack 429 honors `Retry-After` before retrying.

### Google Drive source

Create a Google Cloud service account, enable the Drive API, and place its JSON
key in the environment variable named by `secrets.credentials`. Share each
configured folder and file with that account. The connector requests the
`https://www.googleapis.com/auth/drive.readonly` scope. It needs permission to
list files, read text content, list file labels and sharing permissions. Native
Google Docs also require owner, organizer, file organizer or writer access to
list revisions, since Drive does not return `headRevisionId` for them. Grant
access to each document rather than relying on a parent listing alone.

```yaml
sources:
  - id: drive
    type: drive
    containers: [engineering-folder-id, meetings-folder-id]
    settings:
      transcript_candidate_folder_ids: [meetings-folder-id]
      meeting_transcript_label_id: label-id-from-drive
      # Optional: externally reachable HTTPS /hooks/drive endpoint
      notification_url: https://hearsay.example.com/hooks/drive
    secrets:
      credentials: HEARSAY_DRIVE_CREDENTIALS
```

`containers` is an explicit list of direct parent folder IDs. It is not
recursive and `*` is refused. The transcript candidate IDs must be members of
`containers`; the remaining folders contain general documents. The two folder
sets cannot overlap. Create a Drive label with the recommended title
**Hearsay Meeting Transcript**, publish it, and copy its stable ID into this
source's `meeting_transcript_label_id`. The title is never used for matching.
Apply that label directly to a file to opt it in. Candidate folder files with
no exact label or unreadable labels are skipped and never become documents.

Backfill reads one page per call. The runtime stores the folder and Drive page
token in Postgres and resumes after restart. It reads UTF-8 plain text and
Markdown files and exports native Google Docs as plain text. Files without a
head revision ID (or, for native Docs, an accessible revisions list), an author
for a document, or readable sharing permissions are skipped. `webViewLink`
becomes the source URL. If a file has a `calendar_attendee_emails` Drive
property containing comma-separated email addresses, those become attendee
identity hints. Live sync consumes the Drive changes feed using a separate
durable cursor. On first use or after a token expires, it reconciles configured
folders against L0. The source's `refresh` cadence remains the polling fallback
when notifications are unavailable or missed. If `notification_url` is set,
point it to this source's externally reachable `/hooks/<source id>` endpoint;
the connector renews its Drive notification channel before it expires.

If a file leaves a configured folder, is deleted, or loses the exact meeting
transcript label, live sync retracts it from current context. Moving a document
back or reapplying the published label to a transcript in a candidate folder
restores the same file id with freshly read content and sharing permissions.
Polling and token-expiry recovery perform the same checks. The prior tombstone
and revisions remain in L0 history. Keep the service account able to read file
metadata, labels, content, revisions and permissions after re-entry; an
unreadable label or file cannot restore it.

### Obsidian source

Mount one local vault into the connectors container and use its absolute path as
`settings.root`. The process must run on a host that can read the mount. For
example, mount the host vault at `/mnt/vault` and configure:

```yaml
sources:
  - id: notes
    type: obsidian
    containers: [Notes, Projects] # vault-relative folders, recursively included
    settings:
      root: /mnt/vault
      owner: {source: people, kind: user, native_id: owner-1}
      templates: [Notes/Templates, Projects/template.md]
      # public: true            # explicit opt-in; absent is private to owner
      # permission_version: v2  # bump on a return to a prior ACL
```

The root, owner identity and at least one allowed folder are required. `owner`
uses the connector identity fields (`source`, `kind: user`, `native_id`, and
optional `handle`, `display_name`, `email`); map it to a principal in
`principals/` for private reads. `containers` are clean vault-relative folder
paths, never `*`, and include nested folders. `templates` are excluded paths,
including descendants when a path is a directory. `.obsidian/`, `.trash/`,
symlinks, canvas files, attachments and other non-Markdown files are skipped.
The connector reads Markdown as UTF-8 and stores its frontmatter in `native`.
Vault-relative artifact paths percent-escape unsafe filename bytes (for example, a
space becomes `%20`) to satisfy the L0 native-id contract.

The initial backfill is paged and its cursor is stored in Postgres. Polling on
the source's refresh cadence adds edited notes and retracts notes that vanish,
move, or leave the configured folders. It reads the existing L0 inventory so
removals are still found after a process restart. ACL and owner changes start a new bounded backfill after restart and create
new permission revisions. If an ACL is changed back to a prior value, set a new
`permission_version` to prevent an earlier identical revision from deduplicating
that transition.

### Generic tracker source

For a tracker with no connector of its own (Jira, Linear, an in-house one), a
small sender that the team runs posts tickets and comments to the connectors
service's `/hooks/<source id>`. Hearsay never calls the tracker, and backfill
means the sender posts everything again. The request shapes, a worked curl
request and a sender sketch are in
[the connector contract](connector-contract.md#generic-tracker).

```yaml
sources:
  - id: linear
    type: tracker
    containers: [ENG, SEC]              # project keys; `*` is refused
    settings:
      access:                           # required; one entry per project
        ENG: [{kind: public}]
        SEC: [{kind: group, native_id: security}]
      ticket_acl: false                 # optional; true lets a ticket carry its own acl
    secrets:
      token: HEARSAY_TRACKER_TOKEN      # required; the sender's bearer token
```

The sender sends `Authorization: Bearer <token>` with the value of the named
variable. A request without it is refused with 401 and nothing is read.

A ticket request may include `state`: one of `proposed`, `started`, `blocked`,
`completed` or `abandoned`, mapped by the sender. For example,
`"state": "started", "status": "In review"` emits
`payload.state = {"core": "started", "native": "In review"}`. An empty
`status` omits `state.native`. `status` remains a free string in
`payload.native`, and without `state` no state is inferred from it or from
text. An unknown or empty `state`, or a `status` over 64 bytes when `state` is
given, is refused with 400 and writes nothing. `state` is ticket-only: a
non-deletion comment carrying it is also refused with 400 and writes nothing,
as are other fields inapplicable to its kind. Deletions still read only ids.

Access fails closed. Each project in `containers` needs an access list in
`settings.access`, written the way the
[contract](connector-contract.md#acl-entries) writes one. `public` means
everyone Hearsay knows. `group` and `identity` name a group or a person in a
source, which is this one when `source` is left out. A missing entry, an empty
list, and an entry for a project that is not in `containers` are all startup
failures. A project not in `containers` is refused with 403.

A `group` entry is read by the `members` of the team whose identities name
it. Hearsay cannot ask the tracker who is in a group, so the team lists them.
An `identity` entry is read by the principal whose identities name it, and the
same identity resolves the author of what that person posted:

```yaml
- id: security
  kind: team
  members: [kyle]
  identities:
    - source: linear
      native_id: security
- id: kyle
  identities:
    - source: linear
      native_id: u-17          # the tracker's account id the sender posts as `id`
```

With `ticket_acl: true`, a ticket may carry its own `acl`, which replaces its
project's list, and its comments carry the ticket's list. Hearsay trusts the
sender with it the same way it trusts the sender with the ticket's text. Leave
it off unless the tracker restricts individual tickets.

A scope maps the tracker's items to entities with `tracker`, the same as for
GitHub. Ticket `ENG-42` is `tracker:linear:ENG#ENG-42`, and a ticket's parent
places it in the hierarchy:

```yaml
- id: api
  sources: [linear]
  tracker:
    source: linear
    project: ENG
```

`read_only` changes nothing: the connector never writes to the tracker.

### Agent session source

Agents post their own session events to this source: the session starting and
ending, its turns and its tool calls. Hearsay does not fetch anything for it.
Each event is one `POST /hooks/<source id>` on the connectors service.
[The connector contract](connector-contract.md#agent-sessions) has one
example request per kind.

```yaml
sources:
  - id: agent-sessions
    type: agent
    containers: ["*"]        # or the ids of the agents that may post: [shed]
```

It takes no `settings` and no `secrets`. An agent authenticates with the API
token its principal names in `token_env`, sent as `Authorization: Bearer
<token>`, and the events are authored by that agent. The connectors service
reads every agent's `token_env` when it starts. It refuses to start if a named
variable is unset or empty, if two agents share a token, or if no agent has a
`token_env`, because then nobody could post. `containers` are principal ids of
kind `agent`, or `*`.

A request names the person the session acts for in `on_behalf_of`. That person
must be a configured `human`. The events' access list is that person and the
agent, as `identity` entries in this source whose native ids are their
principal ids. For a principal to read the events, and for their authorship to
resolve, list that identity on the principal:

```yaml
- id: kyle
  identities:
    - source: agent-sessions
      native_id: kyle
```

The distiller does not distil these events. They record what an agent did,
and they are not team knowledge.

### Conversation source

A person's conversation with their agent (Kern), which the agent posts to
Hearsay one message at a time. Hearsay does not fetch anything for it. Each
message is one `POST /hooks/<source id>` on the connectors service, and the
owner's words and the agent's answer of an exchange are two requests.
[The connector contract](connector-contract.md#conversation-kern) has the
request, its responses and the stored event.

Valid posts return `202` with a durable queued receipt. Acceptance and
authenticated receipt lookup use local storage without accessing Postgres;
ingestion replay determines the eventual stored, unchanged or deleted outcome.

<!-- example: conversation/hearsay.yaml -->
```yaml
sources:
  - id: kern
    type: conversation
    containers: [kyle]       # the owner's id, or "*"
    settings:
      owner: kyle            # required: one configured human principal
      agents: [kern]         # required: the agent principals allowed to post

principals:
  - id: kyle
    kind: human
    identities:
      - source: kern
        native_id: kyle
  - id: kern
    kind: agent
    class: worker
    token_env: HEARSAY_KERN_TOKEN
    scopes: ["*"]            # required of every agent
    identities:
      - source: kern
        native_id: kern

scopes:
  - id: memory
    sources: [kern]
```

| Setting | |
|---|---|
| `owner` | The principal id of the one human whose conversation this is. It must be a configured `human`. Every event the source stores has an access list naming this person alone, so nobody else, and no agent acting for anybody else, reads the conversation or what is distilled from it. |
| `agents` | The agent principals allowed to post. Each must be a configured `agent` with a `token_env`, no two sharing a token. |

The source takes no `secrets` and adds no environment variable of its own. An
agent authenticates with the API token its principal names in `token_env`, sent
as `Authorization: Bearer <token>`, and the events are authored by that agent.
The connectors service refuses to start if a listed agent's variable is unset
or empty, if two allowed agents share a token, or if a setting is not one of the
two above. An agent that holds a token but is not in `agents` is answered 403
rather than 401.

`containers` is the owner's id or `*`: the only container is the owner's
stream, so any other id is a startup failure. The owner and every allowed
agent must list an identity `{source: <source id>, native_id: <principal id>}`
as above. That mapping resolves an event's author to its principal and is what
lets the owner read their own events, so the service refuses to start without
it.

The messages are distilled as a conversation, per `thread`, not as chat. The
posting agent reads them only as an agent acting for the owner.

### Work updates source

Factories and agents post projects, workstreams and updates to this source.
Hearsay distils them as ordinary issues and messages; projects and workstreams
also declare runtime entities. New projects and repositories need no config
change. [The connector contract](connector-contract.md#work-updates)
has the request examples and L0 mapping.

<!-- example: work/hearsay.yaml -->
```yaml
sources:
  - id: projects
    type: work
    containers: ["*"]
    settings:
      posters: ["*"]          # default: all agent principals with token_env
      attributors: [factory]  # default: []; posters trusted to supply author

principals:
  - id: factory
    kind: agent
    class: observer
    token_env: HEARSAY_FACTORY_TOKEN
    scopes: ["*"]            # required on an agent; irrelevant to posting

scopes:
  - id: work
    sources: [projects]
```

`containers` must be exactly `["*"]`, and the source takes no `secrets`.
Settings refuse unknown fields. `posters` defaults to `["*"]`, all agent
principals with `token_env`, or lists explicit agent principal ids.
`attributors` defaults to `[]`. Every explicit poster and every attributor
must be an agent principal with `token_env`, and each attributor must be
allowed by `posters`. The connectors service reads every allowed poster's
token at startup and refuses an unset or empty variable, two posters sharing
a token, or no poster with a token. An excluded agent's missing token does
not stop this source. Class is not consulted: an `observer` may post.

The bearer token authenticates the poster. Without `author`, that agent is
the author. With `author`, only attributors may name a configured human or
agent principal, and the poster is retained as an `agent` participant. Work
identities use principal ids without an explicit `identities:` mapping;
the agent session source still requires its explicit mapping.

Projects with `repos` defer read access to every declared repository's
current access. Without repos, only the poster and author may read the
project. Workstreams and updates inherit their project's current ACL.
Changing that list re-emits live children before the project post succeeds.
Interrupted propagation is completed by an identical repost or the runtime's
startup reconciliation poll, with retries on subsequent polls. Run only one
connectors process per work source, as in the shipped deployments: project
locks are held in that process. Route `/hooks/<source id>` to its listener
behind TLS, for example through `tailscale serve`.

#### Documents, decisions and the owner source

A `work` source also accepts `document` and `decision` requests for the
projects and workstreams it holds: a sealed spec, a ruling, an assumption a
chief of staff made. They carry the project's access list like workstreams and
updates do. The request shapes are in
[the connector contract](connector-contract.md#documents-and-decisions-on-the-work-source).

One work source can record documents and decisions for the projects of
another, so that who spoke is a matter of which source the record arrived on,
not of what the record claims. The second source is the **owner source**. It is
a `work` source whose `owner_of` setting names the first:

```yaml
settings:
  owner_of: projects   # the work source whose projects this source records for
```

An owner source holds no projects, workstreams or updates of its own and
answers 400 to those kinds. It accepts documents and decisions, and their
deletions, only for projects and workstreams the named work source holds, and
answers 409 for any other. Its records are in the project's container, and
their access list is that project's: it follows every project post that adds,
removes or replaces `repos`, before the project post answers 202, and the
startup and periodic reconciliation completes an interrupted propagation.
`hearsay config validate` refuses an `owner_of` that names the source itself, a
source that is not of type `work`, one that is not configured, or another
owner source. An owner source takes the same `posters`, `attributors` and
principal tokens as a work source.

A decision id, and a document id, names at most one record in its project,
across the work source, its owner source and every workstream. A post that
would hold an id a second time elsewhere in the project is answered 409 and
says where it is held. Run both sources of a pair in one connectors process,
as the shipped deployments do: the lock that makes this check hold is shared in
the process.

The **publisher** is an agent principal, such as Osmia's, that posts to both
sources as an `attributor` and names the person who said it in `author`. Put it
in `attributors` on each source, and list the person as a `human` principal so
that `author` resolves. The source a record arrives on, not its `author`, is
what a scope's `authority/` policy can rank or ratify
([authority](#authority)), so the owner's rulings go to the owner source and a
chief's assumptions to the work source:

<!-- example: work-owner/hearsay.yaml -->
```yaml
sources:
  - id: projects
    type: work
    containers: ["*"]
    settings:
      posters: [osmia]
      attributors: [osmia]
  - id: projects-owner
    type: work
    containers: ["*"]
    settings:
      owner_of: projects      # records documents and decisions for projects
      posters: [osmia]
      attributors: [osmia]

principals:
  - id: osmia
    kind: agent
    class: observer
    token_env: HEARSAY_OSMIA_TOKEN
    scopes: ["*"]
  - id: kyle
    kind: human

scopes:
  - id: work
    sources: [projects, projects-owner]
```

**Reading them back.** On `get_bundle` and `traverse` of
`work:<work source>:<project>` or `...#<workstream>` — the work source's entity,
for the owner source's records too — a document is a `spec` section, and a
decision is an entry of the entity's decision log with its outcome, `decider`,
status and the L1 document holding its full record (`get_l1`: context,
rationale, rejected options, links). A decision is served on the entity it
belongs to: a workstream's read also serves its project's decisions, which it
inherits, and a project's read does not serve its workstreams'. A decision is
`superseded`, by the decision that names it, exactly when another held decision
names it in its latest revision's `supersedes`, and `current` otherwise; a
superseded decision keeps the tier its own source gave it and makes nothing
contested. Documents and decisions are readable by whoever may read their
project as it stands: when its `repos` change, once the distiller has processed
the change, a reader who lost access is served none of them, by a bundle, a
traversal or a fetch by handle. Their tier is
[the source's](#authority-by-source), and nothing else's.

Each POST is one JSON object, at most 4 MiB. Unknown fields are refused.
`state` and `status` belong only on projects and workstreams. `status` requires
`state` and has at most 64 bytes. **An update carrying `state` or `status`
(including `status` alone) gets 400**, with a reason saying the fields are not
allowed on an update. A deletion carries only ids and `deleted: true`.
`repos` belongs only on projects and `touches` only on workstreams. Their
source ids must be configured; repositories may arrive later.

| Status | When |
|---|---|
| 202 `{"status":"queued","receipt":{"id":"<receipt>","sequence":1}}` | Durably accepted locally; authoritative Work checks and access propagation execute during replay |
| 400 | Invalid request; the body says why |
| 401 | Missing or unknown token |
| 403 | Poster excluded, attribution from a non-attributor, or author not a configured human or agent |
| 405 | Unsupported method; authenticated GET of `/hooks/<source>/receipts/<receipt>` retrieves an outcome |
| 409 | An acceptance identity reused with different bytes |
| 410 | Acceptance identity has expired; no new acceptance is made |
| 413 | Body over 4 MiB |
| 503 | Durable acceptance or storage unavailable; retry the same identity and bytes |

Database-dependent conflicts such as a missing project/workstream, revision-key
reuse or inadmissible supersession resolve through the receipt. An ingestion
acknowledgement does not establish that project access propagation completed.
See [asynchronous acceptance](connector-contract.md#durable-asynchronous-acceptance-and-replay).

## `scopes/`

A scope is a named bundle of sources: what is *relevant* to a piece of work.
Scopes filter for relevance and ACLs grant permission, and they are never the
same mechanism — a scope never widens what a principal may read.

```yaml
- id: api                    # required
  name: Acme API             # optional; what people call it
  sources:                   # required; at least one
    - github                 # a source id on its own takes everything it ingests
    - source: discord        # or a mapping, to take some of its containers
      containers: ["824100000000000001"]
  tracker:                   # optional
    source: github
    project: acme/api
  entities:                  # optional; code entity ids this scope is about
    - code:acme/api
```

`tracker` is the mapping the design doc asks for: which tracker this scope's
`tracker_item` entities come from. Item `1234` of the scope above is entity
`tracker:github:acme/api#1234` — `tracker:<source>:<project>#<item>`. The source
id rather than a vendor abbreviation, so two trackers with the same project key
in different sources stay apart and an entity id reads back to the source that
owns it without a lookup, the way an event id does.

The mapping is also what makes the tracker's own hierarchy part of the entity
map. A GitHub sub-issue is `part_of` its parent issue — item `1235` under
`tracker:github:acme/api#1234` — where a scope's tracker maps the parent's
repository too; a parent in a repository no scope's tracker maps is no entity,
so it is no edge. Moving a sub-issue to another parent, or out of one, replaces
the edge, and the item inherits its new ancestors' stances. This is the
tracker's rank in the hierarchy (see `code/` below), and it only ever places
tracker items.

A scope's tracker must be a source the scope covers: a tracker whose items the
scope never ingests would map nothing. A container the source does not ingest is
an error too, for the same reason — the scope would be filtering for something
that is never there.

## `principals/`

Who someone is, in every source they appear in. Without this a stance has no
consistent author and authority cannot be checked, which is why this is the
part of onboarding worth spending effort on.

```yaml
- id: kyle                   # required; the id stances, owners and authority use
  name: Kyle Penfound        # optional
  kind: human                # optional; human (the default), agent or team
  token_env: HEARSAY_KYLE_TOKEN # required when this person calls the API
  scopes: ["*"]            # optional on a human; omitted means every scope
  identities:                # required without a work source; at least one
    - source: github
      native_id: "MDQ6VXNlcjE="
      handle: kpenfound
    - source: drive
      handle: kyle@acme.example

- id: shed
  kind: agent
  class: worker              # required on an agent: observer, worker, orchestrator, steward
  token_env: HEARSAY_SHED_TOKEN # required when this agent calls the API
  scopes: [code:acme/api]  # required on an agent
  identities:
    - source: github
      handle: "shed-agent[bot]"

- id: api-team
  kind: team
  members: [kyle, shed]      # principal ids; a team may not contain a team
```

An identity needs a `native_id`, a `handle`, or both.

After ingest, `hearsay identities list --config <path>` lists source identities
that have no principal or match several. Set `HEARSAY_DATABASE_URL` or pass
`--database-url`; use `--json` for stable machine output or `--yaml` for
`principals:` entries to copy into this configuration. Merge an entry under an
existing principal when one is suggested; new principal ids are stubs to review.
The command excludes bot identities and Hearsay's own `hearsay` source. It
shows identity hints and counts, never event text, and never edits configuration.

`scopes` lists entity ids such as `code:acme/api` and
`tracker:github:acme/api#1234`, `work:projects:payments-rewrite` and
`work:projects:payments-rewrite#retry-policy`. The `work:` form is
`work:<source>:<project>[#<workstream>]`, checked for syntax only: a grant may
name work before it exists. `"*"` alone grants every scope. A grant covers
the named entity and its `part_of` descendants. The id need not already appear
in `code/` or a source: tracker and work entities arrive from L0. A human who omits
`scopes` gets `"*"`; an agent must list its scopes (or `"*"`), including when
upgrading an existing agent entry. An agent without the field fails config
validation and service startup. Teams cannot have `scopes`.

`token_env` names an environment variable holding a random, distinct API token.
It is never the token value. The API resolves it when it starts and refuses to
start if a human or agent lacks a `token_env`, if its variable is unset or empty,
or if two principals share a token. Teams cannot have tokens. Other services
can read the identity mapping without API credentials, so configuration
validation checks the name but does not require a token for every principal.

For `POST /v1/<call>` and `POST /mcp`, send `Hearsay-Principal: <human id>` and
`Authorization: Bearer <human token>`. An agent acting for the human must also
send `Hearsay-Agent: <agent id>` and `Hearsay-Agent-Token: <agent token>`.
An agent may also send `Hearsay-Session: <session id>` on any API call. The id
is the session artifact id it posted to an `agent` source; the session must
already have a start event for that agent and human. A direct human call with
this header is refused. The header links bundle audits, handle audits and
assertions to the session; `get_session` follows an assertion event id to its
ordered session events and audit records. Session ids use the agent connector's
1–128 byte grammar: letters, digits, `-`, `_`, `.` and `:`.
The agent needs both credentials: possession of the person's token is the
delegation to act for that person, and its own token identifies the agent.
Missing or mismatched credentials are HTTP 401 before a call runs. Put TLS in
front of the API so these bearer tokens are not exposed in transit.

- `native_id` is the source's stable id — a GitHub node id, a Discord user id, a
  Google account id. It survives a rename, so it is the key to match on. It is
  matched byte for byte: a GitHub node id is base64, and its case is meaning.
- `handle` is the login, @-name or email address the source shows: what a person
  can actually type. A handle-only identity stops matching the day its owner
  renames themselves. That is a real cost, and it is still the right default for
  onboarding — write handles to get started, and fill in native ids for the
  people whose history matters. Handles are matched ignoring case and
  surrounding space, so `KPenfound` and `kpenfound` are one handle.

Two principals may not claim the same identity in the same source.

A configured `work` source supplies an identity for every human and agent by
principal id, so `identities` may be omitted when one is configured. Without a
work source, a human or agent still needs at least one explicit source identity.
A team still needs source identities or members. The agent session source keeps
its explicit mapping requirement.

### The id, and how it is minted

A principal id is written by hand, here, and nothing derives it from a source: a
principal outlives any one source's idea of who they are. It is 1 to 64 bytes of
lowercase letters, digits, `-` and `_`, starting with a letter or a digit — the
same shape as a source id and a scope id, so there is one rule for every name a
person types into configuration.

It is then used bare wherever a principal is named: a stance's author, an
`owners` entry, an authority policy, an L1 participant, and an L2 entity of type
`person` or `team`, which carry the type beside the id rather than in it
([design](design.md#l1-distilled-documents)). This is the difference from a code
entity's `code:`, a tracker item's `tracker:<source>:<project>#<item>`, or a
work artifact's `work:<source>:<project>[#<workstream>]` — those
name something *inside* a source and need a namespace to stay apart. A principal
id names nothing inside a source, so it has no prefix and there is nothing to
derive.

### The three kinds

`human` is a person, and is the default because most principals are people.

`agent` is an agent — agents are principals too, and say what they said the same
way a person does. An agent's `class` is what it may read and write
([access control](design.md#access-control)) and is required; a human and a team
do not have one.

`team` is a group. A team owns code entities and stands in a source's ACLs as a
group; it never authors anything, because a team cannot say something — one of
its members does. A team says who it is in one of two ways, and may use both:

- `members`, a list of principal ids. A team may not contain a team, so this is
  a list and not a hierarchy: nest teams in the source, and list the people here.
- `identities`, when the source has the group itself — a GitHub team, a Discord
  role. Then the source keeps the membership and the mapping only has to name
  it, which is what makes a team worth configuring at all.

A team with neither names nobody and is rejected.

A group is looked up by both keys, like anyone else, because a source names one
both ways: a GitHub team is a node id in an ACL and the slug `acme/api-team` in
CODEOWNERS. Writing only the slug is enough, and is what onboarding produces.
Write the group as the source spells it — `acme/api-team`, not the
`@acme/api-team` a CODEOWNERS line carries, the way a tracker item is `1234` and
not `#1234`.

### How an identity resolves

Every event a connector emits carries identity hints: who wrote the artifact,
who else took part, who was mentioned. A hint is what the source says — a native
id, a handle, sometimes an email address — and never a Hearsay principal id
([the connector contract](connector-contract.md)). Turning one into the other is
the resolver's job, and it works from what is written here.

- **Matching is per source.** A handle in one source is no evidence about a
  handle in another, so a person is listed once per source they appear in.
- **Three keys.** The hint's native id, its handle, and its email address, which
  is matched against handles — an identity in `drive` or a calendar attendee is
  written as an email in `handle`, because that is what a person can type.
- **Every key that matches counts.** Keys that agree are one match. Keys that
  name *different* principals are ambiguous, and the identity is left unresolved
  rather than decided by preferring the stable id: they disagree only when this
  file has fallen behind a rename in the source, and quietly preferring one key
  would hide that for good.
- **Nothing is silently dropped.** An identity that is unknown or ambiguous is
  recorded for a person to map. The event keeps the hint — L0 is append-only —
  so authorship comes back on its own once the mapping is fixed and the
  documents are distilled again. No placeholder principal is invented.
- **That record is bounded**, at 4096 distinct identities per process. Its keys
  come from sources, so an unbounded one would hold every bot that ever posted.
  Past the bound a process counts the sightings it dropped instead of keeping
  them, and reports the count beside the list: a non-zero count says the list is
  a sample and the mapping is a long way behind. The events themselves are
  untouched either way, so nothing is lost that re-distilling cannot recover.

### Agent classes

An agent's class is the ceiling on what it may do, from
[access control](design.md#access-control). The four are a chain: each may do
everything the one before it may.

|Class|Reads|Writes|
|---|---|---|
|`observer`|the L1 and L3 of the scopes it is granted|nothing|
|`worker`|its scopes, plus the code entities they link to|`assert` (proposals)|
|`orchestrator`|the same, and it is usually granted several scopes|`assert`, subscribe|
|`steward`|everything ingested|ratify, merge topics|

An agent never gets more than the person it is acting for: a read runs as the
intersection of the agent's grants and theirs. Ratifying and merging topics are
human actions, and an agent does not get them from the steward class alone — the
class exists so the door is there, closed.

Grants are configured with `scopes` on each human or agent, and every API call
runs within the *reach* they add up to. Each principal's scopes are expanded to
everything `part_of` them before the two are intersected, so a person granted
`code:acme/api` and an agent granted `code:acme/api:engine` meet at the engine.
The class then caps the result as the table says: the code entities a scope
links to are the ones the pull requests about it touch. A steward's own
`scopes` do not narrow it: it reaches what the person does. A person reading
directly reaches their scopes and the code they link to.

A document is in reach when it is about an entity in reach, and a document
about no entity is in reach only when the reach is `"*"`. An L0 event is in
reach when a document built from its artifact is, and a topic when what it is
about and the document that opened it are. What is out of reach is answered as
what does not exist: the same not-found body, and for `get_bundle` the bundle an
unknown scope gets. Reach narrows what is relevant and grants nothing: the
source access lists still filter everything inside it. Each bundle's audit
record names the agent's class and counts what reach withheld, apart from what
the access lists withheld.

## `code/`

The map from how people talk about code to where the code is and who owns it.
Hearsay holds no code: an entity is vocabulary, path patterns and ownership.

```yaml
- id: code:acme/api:engine/server   # required; starts with `code:`
  type: service                     # required; project, service, module or symbol
  name: Engine server
  aliases: [engine, the engine]     # what people call it, matched ignoring case
  path_patterns: [engine/server/**] # resolved against HEAD at read time
  part_of: [code:acme/api]          # the hierarchy, seeded
  owners: [kyle]                    # principal ids
  repo:                             # required when path_patterns are set
    source: github
    project: acme/api
  codeowners: .github/CODEOWNERS    # optional; seeds owners for descendants
```

Path patterns rather than file lists, because a refactor should not invalidate
the map. A pull request's document references every entity in its
repository whose `path_patterns` match a path the pull request touches, most
specific first; the paths come from the pull request's event
([connector contract](connector-contract.md#payload)) and are matched, never
stored above L0. `part_of` may not form a cycle: stances inherited from ancestors are a
walk up this hierarchy, and a cycle makes it a walk with no end. An alias may
only mean one thing — an alias that resolves to two entities resolves to
neither.

`part_of` here outranks every other source of the hierarchy:
configuration, then tracker hierarchy, then work declarations, then repository
structure. An entity
with `part_of` set has exactly those parents; they replace, and are never added
to, what a lower source says. An entity without it takes its tracker's parent
where it has one, and otherwise the nearest entity in its repository whose path
patterns contain all of its own: `engine/server/**` is part of the entity with
`engine/**`. Only a `dir/**` pattern contains anything, patterns are compared
and never expanded into files, and an entity under no other is part of its
repository's project, `code:<owner>/<repo>`, where that entity exists. A
derived edge that would close a cycle with a higher-ranked one is dropped and
logged. This file is how a person restructures the hierarchy, and nothing
inferred overrides it.

`codeowners` records where to import ownership from. The assertion worker
imports it when it seeds entities at startup: the last rule covering each path
pattern's directory names the owners, for the entity and its descendants, and an
owner the identity mapping does not resolve is left out. Owners configured here
win. The worker also seeds a project for every repository an entry's `repo:`
names, and a module for each directory at its root (not the dot-directories),
nested into the hierarchy as above.

It reads a GitHub repository through the source's REST API with the source's
`token` — the webhook secret is not needed — which the assertion worker's
environment carries anyway, to answer comment commands
([GitHub source](#github-source)). It reads the repository's metadata, the names of its root directories
on the default branch, and the named file, and nothing else. A `codeowners` file
that is not there is logged and skipped; a repository the token cannot read
stops startup. A repository in a source of another type is seeded from this
directory alone, with a warning, as is every entry when the worker has no
configuration to read repositories with.

## `authority/`

Which principals and which sources can produce **ratified** stances, per scope,
and how sources rank against each other when stances disagree. This is the
design doc's open question answered, and it is the most consequential thing in
the configuration: agents act on ratified stances without asking, cite inferred
ones and proceed, and stop on contested ones
([topics and stances](design.md#topics-and-stances)).

```yaml
- scope: "*"                 # the default every other scope inherits
  ratified_by:
    principals: [kyle, robin]

- scope: api                 # an override for one scope: this team decides in
  ranking:                   # meetings, so a meeting outranks a merged PR
    - meeting
    - merged_pr
    - spec
    - decision
    - issue
    - pull_request
    - commit
    - chat_thread
    - dm
    - agent
  ratified_by:
    artifacts: [merged_pr, spec]
```

**Composition.** A scope's policy inherits every field it does not set from the
`*` policy, which inherits every field *it* does not set from the built-in
default below. A field that is set **replaces** what it inherited; lists are
never appended to. A half-inherited ranking is not readable from the file in
front of you, and being able to read the policy off one file is the point.

A list that is present but empty inherits nothing: `principals: []` means nobody
may ratify by hand in this scope. `ranking: []` is an error rather than "nothing
outranks anything" — leave the field out to inherit.

**A ranking that leaves a class out puts it below every class it lists.** The
omitted classes tie with each other, so between two of *them* nothing outranks
anything and the more recent stance decides — but every class in the list beats
all of them, `agent` included. Leaving a class out is worse for it than ranking
it last. Writing `ranking: [merged_pr, meeting]` is therefore a decision about
all ten classes and not just two: it puts the other eight, `agent` among them,
level with each other and below both. Write the whole order out when you mean
the whole order — the example above overrides one position and still lists ten.

A class that ratifies **on its own** has to be in the ranking in force for the
scope, and the loader refuses a policy where it is not. `artifacts: [spec]`
under a ranking that omits `spec` says a spec is authoritative enough to settle
a topic with no human in the loop and also loses every disagreement it is in,
which is not a policy anyone means to write. Ranking is inherited as readily as
ratification, so this is checked on the policy as it ends up rather than on one
file — narrowing a scope's ranking can contradict a `ratified_by` it inherited
from `*`. It is reported against the file that **set** one of the two, which is
where the contradiction was introduced; a scope that inherited both halves is
not told about a mistake it has no part in.

There is at most one policy per scope, and at most one `*`. Two policies for one
scope would be two answers.

### How a topic's tier is computed

Every read — the bundle's `stances`, `stance_history` and the current-stance
view — computes where a topic stands from the policy in force for its scope,
so a change here takes effect on the next read after a restart, with nothing
re-run. The tier recorded on each stance when it was written is kept as a
record and never served as the topic's tier.

- **The window.** Only live stances stated within `contested_window` before the
  topic's newest live stance are compared. It is measured between stances, not
  from now, so a topic nothing new was said on is served the same way tomorrow.
  A stance its own document's later reading replaced is not live.
- **Current.** Among those, the stance whose evidence ranks highest under
  `ranking` is current; the most recent wins a tie. A merged PR stays current
  over a later chat thread until it falls outside the window.
- **Contested.** Another stance in the window disagrees with the current one,
  the current one does not strictly outrank it, and the reader may read it: a
  stance withheld from a reader by its evidence's access lists does not contest
  anything for them. A reader who may not read the current stance is not served
  the topic at all. Disagreement is what the
  assertion worker recorded — a stance that *changes* the position it followed,
  as opposed to one that *restates* it — never a comparison of the words.
- **Ratified.** Not contested, and the current stance's evidence is a class in
  `ratified_by.artifacts` from a source `ratified_by.sources` accepts, or a
  person ratified it by hand.
- **Inferred.** Everything else.

```yaml
- scope: incidents
  contested_window: 72h      # an incident's decisions are compared over days
```

`contested_window` is a duration — `336h`, not `14d` — and has to be positive.
Like every other field, a scope that sets it replaces what it inherited and a
scope that leaves it out inherits it.

### Artifact classes

Authority is a judgement about *where* something was said. The classes are
coarser than an L0 kind and finer than a source, because a merged pull request
and an open one are the same kind of thing with very different weight.

| Class | What produces it |
|---|---|
| `merged_pr` | A pull or merge request that was merged. |
| `spec` | A wiki page, design doc or ADR — something written to be referred back to. A `work` source's `document` is one too. |
| `decision` | A `decision` a `work` source recorded: a structured outcome, who decided it and what it supersedes. |
| `meeting` | A segment of a meeting transcript. |
| `issue` | A tracker item and its comments. |
| `pull_request` | A change proposal that was not merged, and the reviews on it. |
| `commit` | A commit on a watched branch. |
| `chat_thread` | A thread or burst in an ingested channel. |
| `dm` | A direct message. DMs are not ingested unless a person lists the container. A person's conversation with their agent is one too: a `conversation` source's documents are `dm`, so a policy ranks or ratifies them with the class a private conversation already has. |
| `agent` | An agent turn, or a stance an agent wrote through `assert`. |

The distiller assigns a class to every L1 document it produces, from the
document's kind and the state of the artifact behind it: `pr` is `merged_pr`
when it merged and `pull_request` otherwise, `meeting_segment` is `meeting`,
`wiki_section` is `spec`, `decision` is `decision`, `issue` is `issue`, `commit` is `commit`,
`chat_thread` and `chat_burst` are `chat_thread` unless the container is a
direct-message container, `conversation_segment` is `dm`, and `agent_turn` is `agent`. That is a contract on L1,
written here because authority is what needs it.

### The built-in default

```yaml
- scope: "*"
  ranking:
    - merged_pr              # the team did not merely say it, they shipped it
    - spec                   # written to be referred back to
    - decision               # a structured decision someone recorded as one
    - meeting                # the team talking, with a record
    - issue                  # written down, and about one thing
    - pull_request           # proposed, not agreed
    - commit                 # a decision's trace rather than its statement
    - chat_thread            # said in passing
    - dm                     # said in passing, to one person
    - agent                  # agents propose, people decide
  ratified_by:
    principals: ["*"]        # anybody who can write to the scope may ratify
    sources: ["*"]           # from any source
    artifacts: [merged_pr]   # and a merged PR ratifies on its own
  contested_window: 336h     # stances within 14 days of the newest are compared
```

The design doc fixes four of the ten positions — a merged PR outranks a
meeting, which outranks a chat thread, which outranks a DM — and the rest follow
the same principle: something written down deliberately outranks something said
in passing.

`ratified_by` has three parts and they are not the same rule:

- `principals` is who may ratify **by hand**, with the reaction or the slash
  command. `*` is anyone who can write to the scope. The same people may
  demote a stance, pin an anchor and merge or split topics, and only a
  configured human, never an agent.
- `artifacts` is what ratifies **on its own**, with no human in the loop.
- `sources` restricts where such an artifact may come from. It applies to the
  `artifacts` rule only: a person ratifying is a person, not a source. Use it
  when one source is authoritative and another is a mirror.

A frozen spec and CODEOWNERS are named alongside a merged pull request in the
design doc, but nothing can tell a frozen spec from a draft one, so `spec` is a
deliberate one-line override rather than a default. The same goes for
`decision`: nothing in the built-in default makes a decision, or a document, a
`work` source recorded ratify on its own.

**`decision` is a class of its own, placed directly after `spec`.** A
decision is written down on purpose as a decision, so it ranks with the
documents written to be referred back to and above everything said in passing.
The placement matters only where stances of different classes meet on one
topic, which a decision's own topic never has, so it decides nothing about
which decision is current; it is there so that a ranking that is written out
in full lists every class, and so that a policy can ratify decisions
(`artifacts: [decision]`) without ratifying specs. A class a ranking leaves out
ranks below every class it lists, as for any other.

### Authority by source

Authority is a judgement about *where* something was said, and for the `work`
source it is the source's id that says it. A record posted to the **owner
source** of a pair is an owner's; the same record posted to the work source is
not, whoever it names as `author` and whatever its `decider` says. Hearsay
never reads the author, the attributing poster or the decider to decide a tier:
a document or decision is evidence of class `spec` or `decision` *from the
source it arrived on*, and a policy's `ratified_by.artifacts` and
`ratified_by.sources` rank or ratify exactly that.

Under the built-in default nothing a `work` source records ratifies: every
document and decision is **inferred**. To have the owner source's records
ratified and the work source's left inferred, give the pair's scope a policy
of its own. Decisions and documents of a project are placed under one key,
whichever source of the pair posted them: the first scope that covers the
*work* source's project, and `source:<work source>` where none does. That key is
also the serial key their placement jobs run under, so the two sources' records
of a project are never placed at once. A scope that covers both sources, as
below, is therefore the scope to write the policy for; a scope covering only
the owner source is never the scope its records are placed under.

<!-- example: work-authority/hearsay.yaml -->
```yaml
sources:
  - id: projects
    type: work
    containers: ["*"]
    settings:
      posters: [osmia]
      attributors: [osmia]
  - id: projects-owner
    type: work
    containers: ["*"]
    settings:
      owner_of: projects
      posters: [osmia]
      attributors: [osmia]

principals:
  - id: osmia
    kind: agent
    class: observer
    token_env: HEARSAY_OSMIA_TOKEN
    scopes: ["*"]
  - id: kyle
    kind: human

scopes:
  - id: work
    sources: [projects, projects-owner]

authority:
  - scope: work
    ratified_by:
      artifacts: [spec, decision]   # documents and decisions ratify on their own...
      sources: [projects-owner]     # ...when the owner source posted them
```

With this policy an owner-source document is a ratified `spec` and an
owner-source decision a ratified one, both read on
`work:projects:<project>`. The same records on `projects` are inferred: a
chief's relay of an owner ruling is never ratified, even when it names the owner
as `author` and `decider: owner`.

Two things to know when writing a policy like this one:

- **`ratified_by.sources` restricts every class in `ratified_by.artifacts`.**
  A policy that ratifies owner-source specs and decisions and also keeps a
  merged GitHub pull request ratifying has to list the GitHub source beside the
  owner source. Giving the work scope a policy of its own, as above, avoids it:
  the `*` default still ratifies merged pull requests from any source, and the
  `work` scope's policy governs only what is placed under it. A policy set on
  `*` instead applies to everything, and so has to list every source that
  ratifies anything.
- **A scope's `ratified_by.principals` is inherited**, so anyone it names can
  still ratify a record by hand (`hearsay gestures ratify`); a hand ratification
  is a person's, not a source's.

## `llm/`

Which provider and which model answers each of the three model tiers. The
three names are fixed — `distill` is L0 to L1 in the distiller, `assert` is L1
to L2 in the assertion worker, `embed` is the embeddings retrieval runs on — and
what backs them is configuration, so changing a model is an edit here and no
code change.

```yaml
llm:
  tiers:
    distill:                    # optional; the shipped default is a small model
      provider: anthropic
      model: claude-haiku-4-5-20251001
      max_tokens: 2048
    assert:
      model: claude-opus-5      # provider and the rest keep the defaults
    embed:                      # no default: see below
      provider: <an embedding provider>
      model: <its embedding model>
      dimensions: 1536          # the width of the column, and not a free choice
```

In the directory form this is `llm/anything.yaml` holding what is under the
`llm:` key — `tiers:` and the tiers below it.

| Field | Meaning |
|---|---|
| `provider` | The adapter that answers this tier. This build ships `anthropic`, the default, and `claude-sbx` ([below](#the-claude-sbx-provider)). A provider that cannot do what the tier needs is an error here, not a degraded call later: neither has an embedding model, so neither can back `embed`. |
| `model` | The provider's model id, passed through untouched. |
| `max_tokens` | The answer budget, on `distill` and `assert`. A call site whose prompt needs a bigger one asks for it; this is the default for the rest. Setting it on `embed` is an error, because an embedding has no answer to budget. On `claude-sbx` it is the output-token budget the Claude Code CLI is given (`CLAUDE_CODE_MAX_OUTPUT_TOKENS`). |
| `temperature` | Between 0 and 1, on `distill` and `assert`. Left out, the provider's own default applies. `claude-sbx` refuses it. |
| `dimensions` | The width of the vectors, on `embed`, where it is required. It has to match the `vector(N)` column the embeddings are written to, which holds **1536** (`l1.EmbeddingDimensions`), so a model of another width is a migration and a re-embed of every row rather than a configuration edit. The distiller compares the two at startup and refuses to run on a mismatch. |
| `base_url` | Replaces the provider's endpoint. This is how a gateway goes in front of a provider. `claude-sbx` refuses it. |
| `api_key_env` | The **name** of the environment variable holding this tier's credential, where it is not the provider's usual one (`ANTHROPIC_API_KEY`). Like `secrets:` on a source, this never holds the credential itself. `claude-sbx` refuses it. |
| `timeout` | A duration bounding one attempt, not the call: a retried call may take it several times over. Default 60s; 105s on `claude-sbx`, whose attempt starts a sandbox first. |
| `max_retries` | How many further attempts a transient failure gets — a rate limit, an overloaded provider, a timeout. Default 3; `-1` is none. |
| `backoff` | The first retry's delay, doubled per attempt and jittered. Default 500ms. A provider that asks to be left alone for longer with a `Retry-After` header gets what it asked for instead. |

**A tier the file does not name keeps its default**, so this section is what a
team overrides rather than what it has to write, and a configuration with no
`llm:` at all still has a working `distill` and `assert` tier. Retries, backoff,
rate-limit waits, timeouts and token accounting are the same wherever a model is
called; none of it is any caller's to configure twice.

**The `embed` tier has no default and no shipped provider.** Neither adapter
this build has (`anthropic`, `claude-sbx`) has an embedding model, so
`hearsay config validate` refuses both on `embed` and there is nothing else to
name. Without an embedding adapter, no document is
embedded: documents are written and searchable, and `search` runs on its
full-text half alone — it finds a document by the words the team wrote in it and
never by what it is about.

**Credentials are never in here.** They come from the environment, per provider,
because a configuration repository is checked into git.

### The `claude-sbx` provider

`claude-sbx` answers a tier through the Claude Code the machine's owner is
already logged in to, with no API key. Each call is one tool-free
`claude -p` turn ([headless mode](https://code.claude.com/docs/en/headless))
inside a Docker Sandbox (`sbx`), so the Slack and GitHub text
being distilled never reaches the owner's files, and the sandbox's proxy supplies
the stored login. A tier keeps up to four sandboxes while calls keep coming and reuses them, each call
in a fresh directory and session of its own, so `sbx create` runs a few times
per burst of calls rather than once per call. It is chosen per tier, on `distill` and `assert`, and the
shipped default stays `anthropic`.

<!-- example: claude-sbx/hearsay.yaml -->
```yaml
# Both completion tiers answered by the owner's Claude Code, in reused sandboxes.
sources:
  - id: github
    type: github
    containers: [acme/api]

scopes:
  - id: api
    sources: [github]

llm:
  tiers:
    distill:
      provider: claude-sbx
      model: claude-haiku-4-5-20251001   # passed to Claude Code as written
      max_tokens: 4096                   # the output-token budget
    assert:
      provider: claude-sbx
      model: claude-opus-5
      timeout: 110s                      # optional; the default is 105s
```

Naming `provider: claude-sbx` and a `model` is enough; the rest of the tier keeps
its default, as for any provider.

- **Host-only.** The process needs the `sbx` CLI and its daemon, and a Claude
  Code login stored with it (`sbx secret set`), on the machine it runs on. The
  Compose and Helm deployments do not have either, so `claude-sbx` is not
  available there. It needs Hearsay's processes to run directly on a host; the
  lab runs Hearsay that way from the Apiary repository, and the project ships no
  units for it (see
  [the note in deploy.md](deploy.md#the-claude-sbx-provider-on-a-host)).
  `distiller`, `assert-worker`, `api` and `all` check that `sbx` answers when they build their tiers, and refuse to
  start naming the tier, the provider and `sbx` when it does not.
  `hearsay config validate` never runs that check, so a configuration
  repository's CI needs no `sbx`. No credential variable is read: not
  `ANTHROPIC_API_KEY`, not any other.
- **Refused settings.** `temperature` (the CLI has no temperature control),
  `base_url` and `api_key_env` (there is no endpoint to replace and no key to
  name) are errors on a `claude-sbx` tier, naming the tier and the setting, in
  `hearsay config validate` and at startup alike. A value a tier merely inherits
  never fires the refusal: only what the configuration sets does. So an
  `assert` tier that sets `temperature: 0` for `anthropic` has to drop it
  when it moves to `claude-sbx`.
- **`max_tokens` is the output-token budget.** The tier's value, or the call
  site's own where it asks for a bigger one, is handed to the sandboxed CLI as
  `CLAUDE_CODE_MAX_OUTPUT_TOKENS`. It is never refused or dropped.
- **Timeout.** An attempt that has to start a sandbox covers the start and the
  turn, so the default is **105s** rather than 60s, inside the two minutes the
  distiller and the assertion worker bound a call to. It is an estimate: nobody
  has timed a real start. A configured `timeout` always wins.
- **Sandboxes are reused.** Each `sbx create` asks Docker Hub for the claude
  kit, and an account on Docker Personal is rate-limited, so a sandbox per call
  spent the limit within an hour of a first backfill. A tier keeps up to four
  warm, each a VM capped at 1.5 GB (about 1 GB in use), and removes one no
  call has used for five minutes, because they share the owner's machine with
  everything else it runs. A distiller whose
  `distill` tier is `claude-sbx` works on four documents at once to match; the
  assertion worker's calls are serialized and use one. A sandbox a call broke
  is discarded, and all of them are removed when the process stops. A create Docker Hub refuses for its rate limit
  fails as a rate limit and waits ten minutes before it is tried again.
- **Usage limits.** When the subscription's usage limit is hit, the attempt
  fails as a rate limit and is retried when the CLI says the limit resets,
  however far away that is. Only the caller's own deadline ends the wait — the
  two minutes the distiller and the assertion worker give a baseline call — so
  in practice a limit that resets later than that fails the call.
- **Cost.** The cost Hearsay records for a call is the figure the CLI reports:
  what the call would have cost at **API prices**, an estimate and not what the
  subscription costs you. Hearsay sums it as reported and derives no price from
  tokens. A tier with no such report, such as `anthropic`, shows no cost at all.
- **Structured answers.** A schema goes to the CLI's own structured output and
  is still checked by Hearsay against the schema the caller wrote. A turn that
  ends without a structured answer, or without text, is an error, never an empty
  answer.

### Jev: `llm.judgments`

`llm.judgments` configures Jev (TypeSafe's System One), which answers the
yes/no questions Hearsay's decisions are made from. It is separate from
`tiers`; in a directory repository it sits beside `tiers` in one `llm/*.yaml`
file. The distiller and the assertion worker require it: started with a
configuration, either one refuses to start without a `model`, or without the
key `api_key_env` names. Started without one, they have nothing to judge and
need neither. The API and the other commands never call Jev.

Jev makes judgments and code makes decisions ([the judgments](jev-evaluation.md)):

- **A document's outcome.** The distill tier writes the summary and the outcome
  sentence; four questions decide whether that outcome is resolved, decided,
  proposed, open or none. The first confident yes, in that order, wins; with
  none the document concludes nothing.
- **Which topic an assertion continues.** The assert tier writes each position
  and the question it answers; one question per candidate topic asks whether it
  is the same question. The most probable confident yes wins; with none the
  assertion opens a new topic. Wrong matches are one `hearsay topics merge` or
  split to undo.
- **Whether a stance changes or restates.** A confident yes to "same answer"
  restates the current position; anything else changes it.

Only a confident yes counts: a yes below `threshold`, and every no, is a no.
A Jev call that fails after its retries, or answers malformed, fails the job,
and the queue retries it as it would a failed model call.

```yaml
llm:
  judgments:
    model: jev-latest            # requested model; each judgment records the version that answered
    api_key_env: HEARSAY_JEV_API_KEY
    threshold: 0.8
    timeout: 2s
    total_timeout: 5s
    max_retries: 1
```

| Field | Meaning |
|---|---|
| `model` | Required by the distiller and the assertion worker: `jev-latest`, or `~typesafe/jev-latest` through OpenRouter. Each judgment records the version that answered, and a journaled answer is never re-asked of a newer one. |
| `api_key_env` | Credential variable name, default `HEARSAY_JEV_API_KEY`. Never put its value here. |
| `base_url` | Optional absolute HTTP(S) endpoint, default `https://api.typesafe.ai`; `https://openrouter.ai/api` with an OpenRouter model id and key reaches Jev through OpenRouter. No URL credentials, query or fragment. |
| `threshold` | The confidence a yes must reach to count, above 0 and at most 1; default 0.8. |
| `timeout` | Per attempt; default 2s, maximum 30s. |
| `total_timeout` | Per call including retries and waits; default 5s, maximum 1m. |
| `max_retries` | Additional attempts; default 1, `-1` disables retries, maximum 5. |
| `backoff` | Default 100ms, maximum 5s. Retry-After is honored only within the remaining deadline. |
| `max_total_tokens`, `max_state_question_tokens` | Local conservative UTF-8 byte upper bounds against the model snapshot: default and maximum 64000 total and 32000 state plus longest question. An oversize request fails before any network IO. |

Every answer is recorded in the judgment journal with the inputs it read, and
a later run over the same inputs reuses it rather than asking again, so a model
upgrade never reinterprets a judgment already made. Worker `/readyz` reports
`judgments.healthy`, `last_failure`, `observations`, `attempts` and `failures`;
a failed last judgment makes the worker unready until a successful judgment.
Routine readiness reads local status without querying Postgres. Reads, search,
authorization, standing, human commands
and gestures, and deletion never call Jev. Confidence is not correctness:
negation, ambiguous topics, proposal-versus-decision and adversarial text are
worth measuring on a team's own sources with `hearsay eval judgments`.

## Validation

```sh
hearsay config validate            # the working directory
hearsay config validate ./config
```

It reports **everything** wrong, not the first thing, with the file, the line
the object starts on, and the field:

```
hearsay: config: ./config is not a valid configuration: 3 problems
  scopes/api.yaml:6: scope "api": sources[1].source: no source is configured with id "discrod"
  scopes/api.yaml:9: scope "api": tracker.project: source "github" does not ingest "acme/apiv2"
  principals/people.yaml:4: principal "kyle": identities[0].source: no source is configured with id "gh"
```

A file that does not parse, or that has a key which is not a field, is reported
on its own: what such a file was meant to say is unknown, so nothing else can be
checked against it. Fix those, run it again, and the rest of the configuration
is checked in one pass.

Beyond the per-field rules above, the loader checks what only makes sense across
objects: every reference resolves (a scope's sources, a policy's principals, an
owner, a team's members, a parent entity), no two objects share an id, no two
principals claim one identity, no team contains a team, no alias means two
things, `part_of` has no cycles, and there is at
least one source and one scope — a configuration with neither ingests nothing
and serves nothing.

An object whose own id is missing or malformed is reported *and* treated as not
being there, so a scope naming a source called `GitHub` is told both that
`GitHub` is not a source id and that nothing of that name is configured, in one
pass rather than in two. A duplicate id is the other way round: something of
that name does exist, so only the collision is reported and everything pointing
at it is left alone.

Run it in CI on the configuration repository. It needs no database, no network
and no credentials, so it is a fast gate on a pull request.

## A complete example

A team using GitHub, Discord and Google Drive. First as one file:

<!-- example: single/hearsay.yaml -->
```yaml
# Hearsay configuration for the Acme API team.
sources:
  - id: discord
    type: discord
    containers:
      - "824100000000000001" # #eng
      - "824100000000000002" # #eng-infra
    secrets:
      token: HEARSAY_DISCORD_TOKEN

  - id: drive
    type: drive
    containers:
      - 1AbCdEfGhIjKlMnOpQrStUvWxYz # the Engineering folder
      - 1MeetingsFolderId # transcript candidate folder
    refresh: 15m
    settings:
      transcript_candidate_folder_ids: [1MeetingsFolderId]
      meeting_transcript_label_id: 1PublishedLabelId
    secrets:
      credentials: HEARSAY_DRIVE_CREDENTIALS

  - id: github
    type: github
    containers: [acme/api, acme/infra]
    refresh: 2m
    secrets:
      token: HEARSAY_GITHUB_TOKEN
      webhook_secret: HEARSAY_GITHUB_WEBHOOK_SECRET

  - id: projects
    type: work
    containers: ["*"]
    settings:
      attributors: [shed]

scopes:
  - id: api
    name: Acme API
    sources:
      - github
      - source: discord
        containers: ["824100000000000001"]
      - drive
    tracker:
      source: github
      project: acme/api
    entities: [code:acme/api, code:acme/api:engine/server]

principals:
  - id: kyle
    name: Kyle Penfound
    token_env: HEARSAY_KYLE_TOKEN
    identities:
      - source: github
        native_id: MDQ6VXNlcjE=
        handle: kpenfound
      - source: discord
        native_id: "302100000000000003"
        handle: kyle
      - source: drive
        handle: kyle@acme.example

  - id: robin
    name: Robin Okonkwo
    token_env: HEARSAY_ROBIN_TOKEN
    identities:
      - source: github
        handle: robinok
      - source: discord
        handle: robin

  - id: shed
    name: shed
    kind: agent
    class: worker
    token_env: HEARSAY_SHED_TOKEN
    scopes: [code:acme/api, "work:projects:payments-rewrite"]
    identities:
      - source: github
        handle: shed-agent[bot]

  # The GitHub team owns the engine, so the source keeps the membership and
  # this only has to name it.
  - id: api-team
    name: API team
    kind: team
    identities:
      - source: github
        native_id: MDQ6VGVhbTE=
        handle: acme/api-team

code:
  - id: code:acme/api
    type: project
    name: API
    aliases: [api, the api]
    repo:
      source: github
      project: acme/api
    codeowners: .github/CODEOWNERS

  - id: code:acme/api:engine/server
    type: service
    name: Engine server
    aliases: [engine, the engine, engine server]
    path_patterns: [engine/server/**]
    part_of: [code:acme/api]
    owners: [kyle, api-team]
    repo:
      source: github
      project: acme/api

authority:
  - scope: "*"
    ratified_by:
      principals: [kyle, robin]

  - scope: api
    # This team decides in meetings, so a meeting outranks a merged PR here.
    # All ten classes are listed: one left out would rank below every one that
    # is, `agent` included.
    ranking:
      [meeting, merged_pr, spec, decision, issue, pull_request, commit, chat_thread, dm, agent]
    ratified_by:
      artifacts: [merged_pr, spec]

llm:
  judgments:
    model: jev-latest
    api_key_env: HEARSAY_JEV_API_KEY
  tiers:
    # The distill tier keeps the shipped provider and model and gets a bigger
    # budget; assert keeps everything but the model. A tier nobody names here
    # is the default, and there is no embed tier because this build ships no
    # embedding provider to name.
    distill:
      max_tokens: 4096
    assert:
      model: claude-opus-5
      temperature: 0
```

And the same thing as a directory. The lists move into files, one object or many
per file, and nothing else changes:

<!-- example: dir/sources/discord.yaml -->
```yaml
# sources/discord.yaml — one source, so one mapping rather than a list.
id: discord
type: discord
containers:
  - "824100000000000001" # #eng
  - "824100000000000002" # #eng-infra
secrets:
  token: HEARSAY_DISCORD_TOKEN
```

<!-- example: dir/sources/drive.yaml -->
```yaml
# sources/drive.yaml
id: drive
type: drive
containers:
  - 1AbCdEfGhIjKlMnOpQrStUvWxYz # the Engineering folder
  - 1MeetingsFolderId # transcript candidate folder
refresh: 15m
settings:
  transcript_candidate_folder_ids: [1MeetingsFolderId]
  meeting_transcript_label_id: 1PublishedLabelId
secrets:
  credentials: HEARSAY_DRIVE_CREDENTIALS
```

<!-- example: dir/sources/projects.yaml -->
```yaml
id: projects
type: work
containers: ["*"]
settings:
  attributors: [shed]
```

<!-- example: dir/sources/github.yaml -->
```yaml
# sources/github.yaml
id: github
type: github
containers: [acme/api, acme/infra]
refresh: 2m
secrets:
  token: HEARSAY_GITHUB_TOKEN
  webhook_secret: HEARSAY_GITHUB_WEBHOOK_SECRET
```

<!-- example: dir/scopes/api.yaml -->
```yaml
# scopes/api.yaml
id: api
name: Acme API
sources:
  - github
  - source: discord
    containers: ["824100000000000001"]
  - drive
tracker:
  source: github
  project: acme/api
entities: [code:acme/api, code:acme/api:engine/server]
```

<!-- example: dir/principals/people.yaml -->
```yaml
# principals/people.yaml — several objects, so a list.
- id: kyle
  name: Kyle Penfound
  token_env: HEARSAY_KYLE_TOKEN
  identities:
    - source: github
      native_id: MDQ6VXNlcjE=
      handle: kpenfound
    - source: discord
      native_id: "302100000000000003"
      handle: kyle
    - source: drive
      handle: kyle@acme.example

- id: robin
  name: Robin Okonkwo
  token_env: HEARSAY_ROBIN_TOKEN
  identities:
    - source: github
      handle: robinok
    - source: discord
      handle: robin
```

<!-- example: dir/principals/agents.yaml -->
```yaml
# principals/agents.yaml — agents are principals too.
- id: shed
  name: shed
  kind: agent
  class: worker
  token_env: HEARSAY_SHED_TOKEN
  scopes: [code:acme/api, "work:projects:payments-rewrite"]
  identities:
    - source: github
      handle: shed-agent[bot]
```

<!-- example: dir/principals/teams.yaml -->
```yaml
# principals/teams.yaml — the GitHub team owns the engine, so the source keeps
# the membership and this only has to name it.
- id: api-team
  name: API team
  kind: team
  identities:
    - source: github
      native_id: MDQ6VGVhbTE=
      handle: acme/api-team
```

<!-- example: dir/code/api.yaml -->
```yaml
# code/api.yaml
- id: code:acme/api
  type: project
  name: API
  aliases: [api, the api]
  repo:
    source: github
    project: acme/api
  codeowners: .github/CODEOWNERS

- id: code:acme/api:engine/server
  type: service
  name: Engine server
  aliases: [engine, the engine, engine server]
  path_patterns: [engine/server/**]
  part_of: [code:acme/api]
  owners: [kyle, api-team]
  repo:
    source: github
    project: acme/api
```

<!-- example: dir/authority/default.yaml -->
```yaml
# authority/default.yaml
scope: "*"
ratified_by:
  principals: [kyle, robin]
```

<!-- example: dir/authority/api.yaml -->
```yaml
# authority/api.yaml
# This team decides in meetings, so a meeting outranks a merged PR here.
# All ten classes are listed: one left out would rank below every one that is,
# `agent` included.
scope: api
ranking:
  [meeting, merged_pr, spec, decision, issue, pull_request, commit, chat_thread, dm, agent]
ratified_by:
  artifacts: [merged_pr, spec]
```

<!-- example: dir/llm/tiers.yaml -->
```yaml
# llm/tiers.yaml — what is under the single file's `llm:` key.
judgments:
  model: jev-latest
  api_key_env: HEARSAY_JEV_API_KEY
tiers:
  distill:
    max_tokens: 4096
  assert:
    model: claude-opus-5
    temperature: 0
```

Both examples are loaded by the tests in `internal/config`, which check that
they are valid and that the two forms produce the same configuration. The
`claude-sbx` example above is loaded there too, and must come out as the two
completion tiers on `claude-sbx`. An example here that stops working stops the
build.

## Not configurable

Named deliberately, so that the absence is a decision rather than an oversight.

- **Nested teams.** A team may not contain a team. GitHub and Discord both nest
  groups; flattening them here keeps membership a list rather than a second
  hierarchy to walk and to check for cycles. Claim the group as an identity and
  let the source do the nesting.
- **Reload without a restart.** Configuration is read once, at startup, and a
  change to it is a restart.
- **Per-scope ACLs.** Access control is inherited from the source at ingest, not
  configured here. A scope filters for relevance, and that is all it does.
- **Anchors.** A scope's anchors are pinned by people in the tools they are
  already in, or inferred; configuring them would be a second place they come
  from ([human feedback loop](design.md#human-feedback-loop)).
- **Secrets.** Configuration names an environment variable; it never holds a
  value. How that variable is populated is the deployment's business.

## Durable owner and private clients

The service subcommands take process flags or environment variables for local
durable storage and private coordination. These settings are separate from the
GitOps YAML schema and from public webhook/API routing. Migration and diagnostic
commands do not open the inbox.

| Flag | Environment | Default / requirement |
|---|---|---|
| `--control-mode` | `HEARSAY_CONTROL_MODE` | `owner` for connectors and development all-mode; `client` for API and workers. Source shards use `client`. Empty or unknown modes are refused. |
| `--data-dir` | `HEARSAY_DATA_DIR` | Required for an owner: existing absolute directory on retained writable local storage. Clients refuse this setting. |
| `--data-retained` | `HEARSAY_DATA_RETAINED` | `false`; an owner requires `true`, acknowledging volume retention across replacement containers. |
| `--control-listen` | `HEARSAY_CONTROL_LISTEN` | `127.0.0.1:8084`; owner only, separate private listener. |
| `--control-url` | `HEARSAY_CONTROL_URL` | `http://127.0.0.1:8084`; clients address the sole owner. |
| `--deployment` | `HEARSAY_DEPLOYMENT` | Required stable deployment identity, matching on every peer and on retained storage. |
| `--control-token-env` | `HEARSAY_CONTROL_TOKEN_ENV` | `HEARSAY_CONTROL_TOKEN`; names an environment variable containing at least 32 credential bytes. |
| `--inbox-max-bytes` | `HEARSAY_INBOX_MAX_BYTES` | `1073741824` (1 GiB) logical retained budget, including identity hashes and local state; minimum 4096. |
| `--inbox-max-pending` | `HEARSAY_INBOX_MAX_PENDING` | `100000` unresolved records; positive. |
| `--inbox-max-payload` | `HEARSAY_INBOX_MAX_PAYLOAD` | `1048576` (1 MiB) per record or state value; positive, at most 4 MiB. |
| `--inbox-outcome-retention` | `HEARSAY_INBOX_OUTCOME_RETENTION` | `168h` (seven days) after a resolved outcome; positive Go duration. |

Flags override environment values. Invalid environment values refuse startup.
The data directory must grant its owner read/write/search and must not grant group
or world write permission; the database file is mode 0600. The runtime validates
these permissions, integrity, schema, deployment and configuration digest, and
refuses a second writer. The operator's retention acknowledgement is required
because a process cannot establish a volume's survival across container deletion.
Do not point it at temporary storage, a shared network filesystem or a mount used
by another owner. API and worker processes connect over the private boundary and
must not mount the database. All peers load the same configuration digest.

Provision the owner directory and supply the private credential through the
service environment or secret mechanism, then start the owner:

```sh
hearsay connectors --config ./hearsay.yaml --deployment team \
  --data-dir /var/lib/hearsay --data-retained --control-listen 127.0.0.1:8084
hearsay api --config ./hearsay.yaml --deployment team \
  --control-url http://127.0.0.1:8084
```

These commands also require the ordinary database and source/model settings for
their service roles. Inbox append, receipt lookup, cursor/resync state and private
messages themselves do not use Postgres. Development `hearsay all` uses one
owner with shared interfaces; give it the same retained-directory and identity
flags. Additional connectors processes use `--control-mode client`, an explicit
source selection and the owner's URL, with no data-directory setting.

For separate hosts or pods, bind the owner to an isolated service address and
restrict connectivity to trusted Hearsay peers. Plain HTTP requires a trusted
private network or encrypted service tunnel; HTTPS URLs can terminate at a private
TLS proxy. The credential is a service secret with access to pending work, not a
public API token. Never expose the private port through public ingress.

Capacity and storage failures refuse acceptance. Retention removes only resolved
payloads/outcomes; pending and retryable records remain. Expired, unknown and
foreign receipts all return not found, which must not be interpreted as a success.
Minimal identity hashes remain budgeted so retries cannot reaccept expired work.
The logical budget differs from physical filesystem usage; leave room for bbolt
pages and file growth. Recovery reattaches the original retained directory and
matching identity/configuration while every other owner is stopped. See the
[inbox storage contract](../internal/inbox/README.md) and
[private protocol](../internal/control/README.md) for failure, retry, retention,
fencing and backup semantics.

Supported Compose and Helm layouts supply one owner with retained writable storage
and private clients with no store mount. Both require one process per role; the
chart refuses unsafe replica counts, disabled storage and shared RWX ownership.
See [deployment operation](deploy.md) for retained volume permissions, private
credentials, maintenance replacement, drain, rollback and paired storage recovery.
An existing inbox is bound to its configuration digest: an ordinary restart with
a different digest is refused, and deleting or editing its metadata is not a
configuration migration. `hearsay reconfigure` moves it, with every service
stopped ([Changing configuration](deploy.md#changing-configuration)).
