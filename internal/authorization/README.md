# internal/authorization

This package owns trusted security epochs and durable security scope fences on
the connectors-owned local control boundary. All processes use the same
`inbox.Backend`, directly in development all-mode or through the authenticated
private client. No operation in this package opens Postgres. Initialization installs a startup
fence, discovers retained pending source records and configured sources' owed
resyncs, and binds them to recovery fences before it can establish serving trust.
Use `WithSources` when constructing an authority that can initialize retained
storage.

A stamp identifies a configuration digest and security epoch. It is not a grant,
an ACL graph, a content generation or a freshness timestamp. An authoritative
authorized result can be reused only for the same operation, normalized arguments,
authenticated human, authenticated agent, effective reach/class and session,
under the same stamp. Missing permission or session proof requires an authorized
authoritative read or refusal. The existing readers retain responsibility for
requested and current revision ACLs, inherited container restrictions, hidden
Work entities and session identity.
`Stamp.RedactionEpoch` records the most recent deletion or policy admission.
Disposable consumers can drop retained request arguments as well as results
even when that obligation completed before they observed its notification.

## Serve a response

Call `Snapshot` before an authoritative read or reusable response lookup.
Pending fences or unavailable/mismatched trust refuse both paths. Keep the stamp
with the authorized result. Immediately before transmitting a response or watch
notification, call `Publish` with that stamp and retain its permit through the
actual write and flush. Release only when that synchronous transmission has
ended. A stamp checked before assembly does not reserve publication.

`Begin` atomically advances the epoch and closes publication admission before
waiting for prior transmissions. Deletion and policy admission also drain
mutations. A security change becomes effective only after that drain succeeds.
A response admitted first finishes before the change can become effective; a
response arriving later is refused. Delayed or disconnected participants cannot
publish with superseded authority.

`Observe` cancels an active watch on an epoch change or lost private connectivity.
Its stop function cancels and joins its goroutine. `Wait` observes durable state,
so notifications can be lost without losing invalidation. Every publication still
contacts the owner atomically. A long-poll message, local channel or unchecked TTL
cannot authorize delivery. Reconnection requires a fresh trusted snapshot and
reauthorization of the result.

Serving is refused across the deployment while any scope fence remains pending.
Fences carry source/container metadata for cleanup and diagnosis, so one source's
unproven visibility also refuses unrelated reads. Acceptances that leave access
unchanged therefore take no fence, as the next section defines. Conversation
ingestion has fixed owner/agent ACLs under the configuration digest and takes none.

## Accept events that change no access

An accepted event is routine when replaying it cannot remove anyone's access to
anything already held. `AdmissionGuard` decides that from local state alone:

- The source's connector claims the source, container, artifact and access list
  that replay will write (`connector.AccessClaimer`). Claims come from trusted
  connector code over a validated request, never from a field saying the event is
  additive. A deletion, tombstone, owed re-sync, unknown payload or connector
  without claims has none.
- A durable ledger per domain of sources holds what Postgres last proved: the
  access lists each container's current visible revisions carry, and, where a
  container holds several lists or artifact ids do not place an artifact, which
  list each artifact is held under. `EstablishAccess` writes it in the admitted
  `reconcile_authorization` stage from one repeatable-read snapshot, together
  with every accepted and still unreplayed request of the domain.

A claim is routine when its container already holds exactly that list, or holds
nothing, and its artifact cannot be held under another one. The first half keeps
readers whose access defers to the container; they must satisfy every list in it.
The second keeps the artifact's own readers. An inherited list is resolved through
the ledger, and a work project's propagated list must already be every child's.
What a routine acceptance adds to the ledger commits before its append, so a lost
response or failed append leaves only a wider comparison. Agent sources share one
domain, because a session id held by two of them is refused as ambiguous.

Everything else begins a fence before its append, exactly as an unproven event
does. In the same transaction the fence narrows or drops what its domain proves:

- A claimed ingestion change leaves the rest of its domain proven. Its artifact,
  and whatever inherits from it, is not comparable again until the domain is
  rebuilt, and every list of its container counts one holder less. The domain is
  dropped when that would leave a list no proven holder, and when the request
  propagates, has no claim or names a container that holds nothing.
- A deletion or re-sync fence drops its source's domain, deployment-wide deletion
  and policy fences drop all of them, and a configuration transition starts with
  none. `Processing` fences leave L0 unchanged and keep every proof.

A routine acceptance relies on one version of its domain's ledger. Its reservation
checks that the domain is still proven, and the append itself is conditional on
that version, so an event proven before a concurrent change is refused by storage
and judged again. A changed source's fence also waits for every record of that
source accepted before it, because admitted source work can replay ahead of its
sequence.

A domain is proven by a later window once no deletion, re-sync, policy change or
interrupted acceptance touches it and its accepted requests can be accounted for.
Rebuilding one that stayed proven leaves the earlier ledger in use until the new
one replaces it. Until a domain is proven its acceptances fence. The window that
proves it compares every accepted and still unreplayed request, in order, with the
ledger it is about to use. Those that are routine under it lose their fences in the
transaction that puts the ledger in use; a running mutation defers that to the
window that replays them. The others keep theirs until that window.

Retained proof belongs to its trust identity and survives restart; bootstrap
fences every retained non-conversation record without consulting it. The ledger
never grants access, orders replay, or completes a fence. Entity, hierarchy and
alias effects of an event take place in distillation, assertion and follower
stages under their own processing fences.

| Source | What its claims rest on | What still fences |
|---|---|---|
| Agent session | The agent and person of the authenticated post, compared per session id across agent sources | An agent's first session for another person; a session id held by another pair or in another agent source |
| Tracker | The project's configured list, the ticket's own `acl`, or the ticket a comment inherits from | A list the project does not hold yet, a ticket moved between lists, a comment whose ticket is unknown in a project with several lists, deletions |
| Work, owner Work | The project's computed list; children inherit it | A project whose list changes or whose children differ, children of an unknown project, deletions |
| GitHub | The repository's visibility in the signed delivery | A visibility change, a delivery owing a re-sync, deletions |
| Slack | The channel's visibility the stream holds | A visibility change, message and reaction removals |
| Discord | The channel's or private thread's list, compared per artifact | A list the channel does not hold yet (a new private thread), visibility changes, message and reaction removals |
| Drive, Obsidian | Collected only inside admitted source work, where fences retire in the same window | Every changed artifact, inside the window |
| Conversation | The configuration digest | Deletion |

A domain compares at most 200,000 artifacts one by one and 1,024 container lists.
Beyond the first limit, claims in a domain or container that holds several lists
fence; beyond the second the domain stays unproven.

## Admit and finish security mutations

Retain a unique operation ID and call `Begin` before a security mutation.
Interrupted admission leaves the fence pending; retry with the same ID.
Completed IDs cannot be reused to admit another mutation. `Pending` supplies
durable recovery obligations, without source payloads.

Connector acceptance installs a fence before committing source access it cannot
prove unchanged.
Admission reservations cover local append, and replay reservations cover the
writer's actual Postgres transaction and durable local receipt outcome.

Ordinary replay cannot pass a deletion or policy fence. Acceptance cannot pass a
policy fence, which refuses it in the transaction that would begin its own fence, so
a refusal leaves nothing pending. A deletion fence admits the local append: it applies
nothing, conflicts with no read (all are refused) and is replayed later under that
deletion's rules. An event whose own fence has completed is refused until the deletion
completes, because its retry has none to hold. A fence and the reservation for its
append commit together. A deletion waits for the appends admitted before it began and
for no later one, so arrivals cannot delay it and concurrent removals do not wait for
each other in a cycle. A later removal takes its own fence and binds its own receipt.

`SettleAbandoned` recovers an acceptance that ended without binding its fence: its
drain was cancelled, storage refused it, its response was lost or its process died.
Nothing is asked of the sender. The owner runs it at startup and as each window
begins ingestion, and it decides only what the owner's storage proves: its own
appends are durable or absent once they return, and a dead owner's have ended. A
pending record of that event is bound to its fence. Otherwise the record was never
appended or has already resolved, and the fence moves to an identity of its own that
no later acceptance can bind. The next window retires it after the same derived
verification as settled source work or a resolved removal. The sender's own retry
begins a fresh fence. Running acceptances and reservations of other processes are
left alone.

Admitted ingestion/source recovery may accept and replay under the still-pending
deletion fences. Each accepted source mutation binds only its own fence to its
receipt; it cannot complete an operator deletion or another source obligation.
`MutateUnder` lets the responsible cleanup consumer work under its exact fences;
other deletion/policy fences still refuse it.

A returned callback with an uncertain transaction is marked finished but remains
reserved. A successful retry of the same acceptance identity or receipt can
retire these finished attempts. Replay must use the receipt-serialized
`PostgresWriter`; its database receipt lock and ledger establish that an earlier
uncertain attempt has finished before confirming the retry. A callback still
running, or an acquisition whose response was lost before the caller obtained its
permit, cannot be retired this way. `SettleAbandoned` retires the running owner's
finished acceptances and `RecoverOwner` those of an owner process that exclusive
storage proves dead. A client's failure and elapsed time never retire a reservation.
Such uncertainty blocks effective revocation until the participant is known
finished; restarting the owner preserves that exclusion.

`Complete` requires the exact fence token, no outstanding reservations and
transactionally checked durable completion evidence. The trusted caller owns
the proof that every affected derived serving path has safe ACLs. Source outcomes
do not retire fences. `Reconcile` records a resolved receipt and its durable binding;
`CompleteResync` records an armed admission and exact settled local obligation.
Both retain the serving fence, including across restart. Recording a source
completion compares its evidence atomically with the exact pending fence.

`SourceCompletions` lists these settled source obligations with their exact
tokens, receipt sequences or resync generations. Before derived processing, select
only the obligations belonging to the admitted ingestion/source work and persist
them with `CaptureSources` under a unique retained boundary identity. Capture
requires no outstanding mutation or publication reservations. The boundary binds
the security epoch, configuration and selected tokens; retry returns that same
boundary, and changing its selected tokens is refused. Later invalidations remain
separate pending obligations.

Capture establishes neither stage admission nor ACL safety. Authoritative
reconciliation must verify the captured work's derived ACLs and current admitted
processing evidence before retiring its exact tokens through `Complete`. A failed
acceptance, interrupted stage, source callback, successful queue drain or completed
content generation cannot establish that proof. Deletion has its own completion
lifecycle and cannot be selected as settled source work.

The connectors owner registers an authorization participant for two ordered
assignments. After ingestion and all admitted source work, `capture_authorization`
captures the exact settled tokens under the window identity. Only positively
resolved receipts and settled resync obligations can enter that capture. An
empty capture is durable too. Restart and repeated delivery reuse the capture;
newer arrivals belong to a later capture.

After assertion, `reconcile_authorization` reads every L1 document belonging to or
citing the captured sources in a consistent authoritative transaction. Every
served ACL grant must be covered by both the retained and current L0 revision's
ACL. Missing provenance, retractions and stale public grants refuse completion.
Container grants still require current container proof on reads. Topics, stances,
aliases, Work discovery and bundle views use these current L1 guards. The check
spans all derived document shapes, including sections and segments that retain
older references. This verification reads ACLs and provenance, never source text,
and does not repair or purge content.

The verification transaction uses the shared commit reservation protocol and
must finish before local retirement. A read-only assignment check, the current
ownership fence and unchanged quiescent security state guard each retirement
atomically. Only captured exact tokens retire. A new invalidation or reservation
refuses remaining retirement; deletion and unsettled resync remain pending.
Per-token completion records recover a partial retirement or lost response.
Verification is repeated after an interrupted attempt. A failed verifier blocks
the window and serving until admitted processing can establish safe ACLs.
Quiet waits and an empty captured source set do not access Postgres.

Distillation, assertion and hierarchy/follower stages use
`service.GuardSecurityStage` because their writes can alter effective reach and
visibility. The logical window/participant/stage fence survives failed execution.
Only complete business evidence under the current assignment can retire it;
assignment replacement races are checked in that same local transaction.
Business transactions retain the control protocol's own ownership fencing.

API and operator CLI deletion use `deletion.ApplyFenced`. A validated request is
journaled locally before admission; its exact deletion fence spans authoritative
redaction, rebuilds, replay and local cleanup. An interrupted request resumes in
the admitted ingestion stage after earlier receipt attempts resolve. Source
receipt deletion fences use that source's existing tombstone and revision rules.

The authorization participant captures exact positively applied deletion tokens
before derived work. After assertion it verifies current provenance ACLs, recorded
rebuilds, outstanding jobs and deletion journal residue. It tombstones pending
`audit` and `audit.*` records that name removed provenance. Pending conversation
reposts of permanently deleted message artifacts and normalized events at an
operator-deleted event identity receive a minimal deleted outcome, including
records beyond the ingestion cutoff. Distinct future event revisions and
unrelated queued work stay pending. Cleanup reads through the last record accepted
before retirement, so it also covers arrivals during the deletion, and retirement
fails if another arrives meanwhile. Only a source can interpret its own queued
requests. Those accepted before the deletion took effect (for a source removal,
before its own receipt) defer its capture to a later admitted replay. Those accepted
afterward do not, and their replay applies the source's deletion rules, like any
arrival after completion.
Cleanup then compacts resolved local payloads.
Only an unchanged security guard and current assignment/ownership
can retire that captured set. Later deletions and unsettled source work stay
pending. Lost responses and partial retirement reuse the retained capture and
exact completed tokens. A database commit alone keeps serving denied.

`MutateAt` supplies delayed audit and projection producers with a reservation
bound to their original security stamp. Hold it through durable append or confirmed
authoritative commit. A deletion drains admitted producers before becoming
effective; a producer prepared under an earlier stamp cannot append or refresh
afterward. Publish disposable results with `Publish` under their retained stamp.
Downstream cache and watch consumers own eviction and buffered notification
handling and must apply these guards before returning or publishing content.
`AppendAuditAt` combines the original response stamp check and audit append in
one local transaction. Its read-only authority guard rejects delayed private
appends after admission; an uncertain append cannot bypass deletion by arriving
after a producer has returned.

## Operate retained trust

Authorization state shares the inbox's exclusive ownership, durable transactions,
capacity limits and fail-closed storage behavior. Security reservations do not
expire. Capacity exhaustion or an uncertain private operation refuses further
protected work; never erase retained state to make it available.

Supported security changes use the API/CLI deletion, source acceptance/resync and
admitted processing paths. Configuration, principal membership, agent class/reach
and policy are immutable within a running process. Their digest binds every
private request and retained authority. A mismatched process cannot join.

Direct database/configuration edits require stopping and draining all serving and
mutation participants before the edit. Retained storage bound to another
configuration refuses startup. `Transition` (used by `hearsay reconfigure` under
exclusive storage and the commit barrier) starts trust for the next configuration
and keeps every pending fence and settled completion. It adds a bootstrap fence,
which startup replaces after re-fencing retained records and owed re-syncs, and one
fence per source of either configuration, which a window retires after verifying
that source's derived ACLs. Reservations of the stopped processes and proven access
end with the old trust.
Do not restart a subset with another digest, silently create empty storage,
advance a content generation, or clear security state by hand. An abandoned
reservation requires proof that its holder can no longer transmit or commit and
explicit recovery by the responsible lifecycle owner.
