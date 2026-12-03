# internal/reconfigure

The offline move of retained durable state to another configuration, behind
`hearsay reconfigure`. [Changing configuration](../../docs/deploy.md#changing-configuration)
is the operator's procedure, with interruption, rollback and reservation
recovery.

`Apply` runs while every service is stopped everywhere. It holds the inbox's
exclusive storage lock, which a running owner makes it fail to take. It cannot
see a client process that is still running, so the caller must have confirmed
that all are stopped. It commits under the `CommitBarrier` it is given, and
refuses without one.

What belongs here: deciding whether the next configuration can settle the
retained source work, and combining the changes of the packages below into one
local transaction. A refusal, or an interruption before that commit, leaves
storage bound to the previous configuration. Repeating a move that committed
changes nothing and reports `Applied` as false. Naming one configuration as both
recovers the reservations of stopped processes.

`ErrUnsettled` refuses a move while accepted records, or an unsettled deletion or
re-sync, belong to a source or container that the next configuration does not
host or allow.

What does not:

- **Security state.** `authorization.Transition` keeps every pending fence and
  starts trust over ([internal/authorization](../authorization/README.md)). A
  changed configuration is never evidence that access lists are reconciled.
- **Storage.** `internal/inbox` opens the retained store, never creates one, and
  rebinds it behind a new ownership fence.
- **Window recovery.** `window.Rewind` restarts an unfinished window from
  ingestion under its identity, cutoff and generation.
- **The commit barrier.** `internal/db` implements it over Postgres; see
  [the handoff contract](../control/README.md#exclude-authoritative-commits-during-handoff).
- **Draining or deleting anything.** Accepted records wait for the next window.
  Draining runs under the previous configuration, and Postgres is never edited.
- **Flags, output and packaging.** `cmd/hearsay` parses the command and prints
  the `Result`, which holds no source or content details. Helm and Compose run
  it.
- **Live reloading.** A configuration takes effect at a restart.
