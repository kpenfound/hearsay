# Telemetry

With `[telemetry] endpoint` set, both services post spans to an OTLP/HTTP
collector at `<endpoint>/v1/traces`, under `service.name` `hearsay`. Spans are
batched in memory and sent every two seconds. A collector that is down delays
nothing; spans wait in a bounded buffer, and those still waiting when a
process dies are lost.

Every attribute is a string. Attributes say who acted and what happened, in
ids, counts and outcomes. No span carries a record's text, a summary, a search
query or the contents of an answer.

A caller that sends a W3C `traceparent` header has its span recorded in that
trace, under the span the header names. Without one, each request starts a
trace of its own. The [client](../client) sends the header when its
`Traceparent` hook is set.

## `hearsay.call`

One per request to `POST /v1/<call>`.

| Attribute | Value |
| --- | --- |
| `hearsay.call` | The call's name, or `unknown`. |
| `hearsay.actor` | `owner` or the agent's name. Absent when the token was refused. |
| `hearsay.as` | The agent the owner read as, when `Hearsay-As` was sent. |
| `hearsay.client` | The `Hearsay-Client` header, such as `cli/search`. |
| `hearsay.scope` | The scope asked for, or the entity of the document read. |
| `hearsay.results` | How many items the answer held. |
| `hearsay.status` | The HTTP status. |
| `hearsay.code` | The refusal's code, when refused. |

## `hearsay.post`

One per request to `POST /hooks/<source>`.

| Attribute | Value |
| --- | --- |
| `hearsay.actor` | Who posted. |
| `hearsay.source` | The source posted to. |
| `hearsay.kind` | The record's kind, once it parsed. |
| `hearsay.deletion` | `true` for a deletion. |
| `hearsay.outcome` | `stored`, `unchanged` or `refused`. |
| `hearsay.code` | The refusal's code, when refused. |
| `hearsay.status` | The HTTP status. |
| `hearsay.client` | The `Hearsay-Client` header. |

## `hearsay.distill`

One per attempt to distill a document. It starts a trace of its own.

| Attribute | Value |
| --- | --- |
| `hearsay.source`, `hearsay.document`, `hearsay.document_kind` | What was distilled. |
| `hearsay.attempt` | Which attempt this was. |
| `hearsay.queue_wait_ms` | How long the document had been queued. |
| `hearsay.outcome` | `distilled`, `retry`, `failed` when the distiller gave up, or `error`. |
| `hearsay.reason` | Why an attempt did not succeed: `timeout`, `unreachable`, `http_error`, `unparseable_response`, `cut_off`, `unparseable_json`, `schema_violation` or `failed_validation`. |

## `hearsay.completion`

One per model call, under its `hearsay.distill` span.

| Attribute | Value |
| --- | --- |
| `hearsay.task` | `distill`. |
| `hearsay.model`, `hearsay.endpoint`, `hearsay.prompt_version` | What answered and with which prompt. |
| `hearsay.source`, `hearsay.document_kind`, `hearsay.attempt` | What was asked about. |
| `hearsay.input_chars`, `hearsay.truncated_chars` | The record's length, and how much of it was left out to fit. |
| `hearsay.context_tokens`, `hearsay.max_tokens` | The configured context and answer limits. |
| `hearsay.prompt_tokens`, `hearsay.completion_tokens` | What the endpoint reported using. |
| `hearsay.context_share_pct` | Prompt tokens plus the answer limit, as a percentage of the context. |
| `hearsay.finish_reason` | `stop`, or `length` for an answer cut off. |
| `hearsay.outcome` | `ok`, or the reason as in `hearsay.distill`. |

The span covers the whole call. The endpoint does not report model load time
separately, so a cold start is a slow call.
