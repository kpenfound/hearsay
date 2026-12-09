# Working on Hearsay

Hearsay is a memory service for one owner's agents: agents post records, a
distiller summarises them, and agents and the owner read them back.
[docs/design.md](docs/design.md) says what it is for and what it leaves out.
Read it before changing behaviour, and when a change would widen that scope,
raise it instead of building it.

## What to protect

- **The contract other programs build on.** Kern and Osmia post and read
  through [`client`](client) and test against
  [`client/hearsaytest`](client/hearsaytest). A change to a record's rules, a
  call's arguments or answer, a status or a code changes all three together,
  and is worth calling out in the pull request.
- **The stand-in agrees with the service.** A journey posts the same records
  to both and compares the answers. Extend it when the rules for accepting a
  record change.
- **Telemetry and logs carry no content.** Spans and log lines name ids,
  counts and outcomes. Record text, summaries, search queries, prompts,
  answers and tokens stay out of both.
- **The source boundary.** An agent reads only the sources it is given, and a
  read outside them looks like a read of nothing.

## How the code is shaped

Prefer the smaller design. This codebase was cut down from a much larger one,
and most of what was removed was machinery for cases that never arrived. Add
a layer, an option or a guard when the problem in front of you needs it.

Validation belongs at the edge: a posted record and a call's arguments are
parsed once into typed values, and the code behind trusts them. Errors are
returned and wrapped with what failed.

Keep documentation about what is true now. Doc comments on exported names and
packages are welcome; other comments usually mean the code wants reshaping.

## Tests

Test behaviour through the running service, as a journey in
[internal/journey](internal/journey): start the API and the distiller against
Postgres, drive them through the hooks, the API and the command line, and
assert on what an agent or the owner would observe. A journey protects one
contract and is named for it. It keeps passing when the code behind the API
is rewritten, which is the point.

Write a focused test only for logic with many cases a journey cannot reach
economically, such as record validation or bundle trimming.

The model and the collector are stand-ins in tests. No test calls a real
model. Nothing waits on a production default: journeys set the distiller's
pacing to milliseconds.

Command-line tables are compared with reviewed files in
`internal/journey/testdata`. `HEARSAY_UPDATE_GOLDEN=1` rewrites them; read the
diff before accepting it.

## Checks

`dagger check` is the gate, and `dagger check -l` lists what it runs. Tests
run only inside Dagger, because they need its Postgres; `gofmt`, `go build`
and `go vet` are fine on the host. Run the checks for what you changed and
say which you ran.

A finding from lint or a failing check is something to fix at its cause, not
to silence.

## Schema

Migrations are plain SQL in `internal/db/migrations`, applied by
`hearsay migrate up` as a deploy step and never at service startup. Once a
migration has shipped, change the schema with a new one.
