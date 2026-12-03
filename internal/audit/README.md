# internal/audit

Protected-response audit replay belongs here. The API produces `audit.event`
records in the sole durable inbox. Each carries an immutable source/caller
envelope and a closed-ACL, ID-only Hearsay audit event. Append uses the original
response security stamp in the same local transaction as the audit.

The owner admits `Drainer` during housekeeping after authorization/deletion
reconciliation. It uses the shared ordered cutoff drainer and PostgreSQL
receipt ledger. Audit and ledger commit together through the admitted outer
transaction boundary. A lost local outcome or uncertain commit retries the same
receipt and event. Records above the fixed cutoff wait for another window.

Replay holds the existing security replay reservation through the actual
transaction and local outcome. It rereads local receipt outcomes after admission,
accepts deletion tombstones as resolved, and checks event/document references
against operator deletion journals and current provenance before writing an
audit. A callback, empty scan or transient error cannot establish successful
replay. Missing handlers and malformed records remain unresolved.

This package neither schedules windows nor assembles responses. Payloads never
carry query text, source text, prompts or completions. PostgreSQL stores ordinary
L0 audit events with their original occurrence times, authors, human participants,
session attribution and ACLs. Session traces and evaluation read those events
after replay.
