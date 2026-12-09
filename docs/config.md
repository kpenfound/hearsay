# Configuration

Hearsay reads one file, `config.toml`, at startup. Pass its path with
`--config` or `HEARSAY_CONFIG`. `hearsay config validate <path>` checks a file
without starting anything and without reading the environment.

The file never holds a secret. Every key ending in `_env` names the
environment variable that does. An unknown key is an error.

## Example

```toml
[listen]
api = "127.0.0.1:8080"
tailnet = "hearsay"
tailnet_dir = "~/.local/state/hearsay/tailnet"

[database]
url_env = "HEARSAY_DATABASE_URL"

[distill]
url = "http://ollama.example.ts.net:11434/v1"
model = "hf.co/unsloth/Qwen3.5-4B-GGUF:Q8_0"
context_tokens = 16384
max_tokens = 1024
reasoning = "none"
quiet = "30s"

[telemetry]
endpoint = "http://127.0.0.1:4318"

[owner]
token_env = "HEARSAY_OWNER_TOKEN"

[sources.osmia-work]
kind = "work"

[sources.kern-work]
kind = "work"

[agents.osmia]
token_env = "HEARSAY_OSMIA_TOKEN"
reads = ["osmia-work"]
posts = ["osmia-work"]

[agents.kern]
token_env = "HEARSAY_KERN_TOKEN"
reads = ["osmia-work", "kern-work"]
posts = ["kern-work"]
```

## `[listen]`

| Key | Default | Meaning |
| --- | --- | --- |
| `api` | `127.0.0.1:8080` | The address the API serves reads and hooks on. |
| `tailnet` | none | A hostname to also serve as on the owner's tailnet, through an embedded Tailscale node, at `https://<tailnet>.<tailnet name>.ts.net`. |
| `tailnet_dir` | none | Where that node keeps its state. Required with `tailnet`, and it must persist: without it every start is a new node to approve. A leading `~/` is the home directory. |
| `tailnet_http` | `false` | Serve plain HTTP on the tailnet's port 80 instead of HTTPS on 443. |

`TS_AUTHKEY`, when set, joins the node on its first start without a login link.

## `[database]`

| Key | Default | Meaning |
| --- | --- | --- |
| `url_env` | `HEARSAY_DATABASE_URL` | The variable holding the Postgres URL. Postgres 16 or later. |

## `[distill]`

The completions endpoint the distiller calls. It is any OpenAI-compatible
chat completions API: Ollama's `/v1`, or OpenRouter with `api_key_env` set.
The API service does not need this table; the distiller refuses to start
without `url` and `model`.

| Key | Default | Meaning |
| --- | --- | --- |
| `url` | none | The API's base URL, ending where `/chat/completions` is appended. |
| `model` | none | The model to ask for, as the endpoint names it. |
| `api_key_env` | none | The variable holding a bearer key, for an endpoint that needs one. |
| `context_tokens` | `8192` | The context length the endpoint serves the model with. Hearsay sizes what it sends to this and cannot change it: set the same number on the endpoint. |
| `max_tokens` | `1024` | The most tokens one answer may take. |
| `reasoning` | none | Sent as `reasoning_effort`. Use `none` for a model that would otherwise think before answering. |
| `quiet` | `30s` | How long a document must go unchanged before it is distilled. |
| `max_delay` | `5m` | The longest a document that keeps changing waits. |
| `timeout` | `5m` | The longest one model call may take. |
| `poll` | `2s` | How often the distiller reads its queue. |
| `attempts` | `5` | How many times one document is tried before the distiller gives up on it. |

Ollama serves a model with 4096 tokens of context on a GPU with less than
24 GiB unless told otherwise, and ignores a context length sent through its
OpenAI-compatible API. Set it where Ollama runs, with `PARAMETER num_ctx` in
the model's Modelfile or `OLLAMA_CONTEXT_LENGTH`, to the value of
`context_tokens`.

## `[telemetry]`

| Key | Default | Meaning |
| --- | --- | --- |
| `endpoint` | none | The base URL of an OTLP/HTTP collector. Spans are posted to `<endpoint>/v1/traces`. Empty sends none. [telemetry.md](telemetry.md) lists the spans. |

## `[owner]`

| Key | Default | Meaning |
| --- | --- | --- |
| `token_env` | `HEARSAY_OWNER_TOKEN` | The variable holding the owner's token. The owner reads and posts everywhere and is the only caller of `status`, `delete` and `redistill`. |

## `[sources.<name>]`

A source is a place agents post records to, at `POST /hooks/<name>`. A name is
lowercase letters, digits, `-` and `_`.

| Key | Meaning |
| --- | --- |
| `kind` | `work`: projects, workstreams, updates, documents and decisions. |

## `[agents.<name>]`

An agent is a caller with a token of its own.

| Key | Meaning |
| --- | --- |
| `token_env` | The variable holding the agent's token. No two callers share one. |
| `reads` | The sources the agent may read. Everything else answers as if it did not exist. |
| `posts` | The sources the agent may post to. |

A token is at least 16 bytes. The API refuses to start when the owner's or an
agent's variable is unset.
