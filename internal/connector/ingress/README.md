# internal/connector/ingress

This package owns local ingestion acceptance, caller-scoped receipts and cutoff
replay. Source adapters authenticate requests and provide a validator to
`Factory`; the validator checks permission, fields and allowlists without
Postgres. `Events` supplies validation for normalized events. Both use
`ingest.*` kinds and preserve a source/caller envelope. The authenticated caller
is supplied by trusted connector code, never copied from an untrusted request.

`Adapter.Accept` returns only after the inbox commit. An acceptance identity is
scoped to source, caller and kind. Retrying an uncertain result requires the same
identity and serialized payload. `Lookup` scopes receipts the same way; HTTP
adapters expose only the receipt and safe outcome fields, never the record's
payload. Unknown, expired and foreign receipts are indistinguishable.

A coordinator captures a durable cutoff with `Backend.CaptureCutoff` and invokes
`Drainer.DrainThrough` only during admitted ingestion work. There is one active
drainer. It reads ingestion records in global sequence order, stops at the first
failure and leaves records above the cutoff untouched. Other inbox kinds,
including audit records, belong to their own replay participants and barriers.
A source absent from the loaded configuration, an unsupported payload, a failed
guard or an unknown write error remains unresolved.

`DrainResult.Complete()` requires a verified scan and no unresolved ingestion.
The coordinator must also require a nil error. Committed and terminal counts
describe the current pass; unresolved counts the entire captured ingestion
batch, including earlier retryable failures. A zero result is unverified and
cannot admit downstream work. A retry does not capture a new cutoff.

`PostgresWriter` uses `l0.Replay` to commit the receipt ledger with the
existing L0 writes and transactional job effects. Custom replay handlers receive
the same Postgres transaction, so source-specific jobs use `queue.Enqueue` in
that transaction. Conversation replay uses the artifact serializer inside it.
The ledger holds receipt identity, an acceptance hash and a safe outcome, with
no source text. A retry after Postgres commit and loss of local acknowledgement
reads the ledger and returns the original outcome, including stored versus
unchanged, without running the mutation again. Pending and retryable local
records persist until replay confirms a commit or a permitted terminal refusal.

The normalized writer permits terminal `rewrite` for a fixed event identity
with different content and `deleted` for the existing operator-deletion replay
rule. Conversation replay permits terminal `deleted` for its permanently closed
message artifacts. Ordinary errors are retryable, never terminal. Receipt expiry
and inbox backpressure follow `internal/inbox`; expiry never establishes success.

`AdmissionGuard` fences security-sensitive acceptance through local commit and
must remain database-free. `ReplayGuard` wraps Postgres replay and local outcome
recording so security owners can serialize or recheck deletion and authorization
fences. The connectors service supplies both hooks and a `RunIngestion`
participant hook; this package owns neither scheduling nor the cross-process
authorization authority. Synchronous commands remain outside this asynchronous
contract.
