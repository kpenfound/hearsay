#!/bin/sh
set -eu

[ "$#" -eq 2 ] || { echo "usage: sh $0 BUNDLE FRESH_STATE_DIRECTORY" >&2; exit 2; }
bundle=$(CDPATH= cd -- "$1" && pwd)
state=$2
for volume in hearsay-dev_pgdata hearsay-dev-inbox; do
  if docker volume inspect "$volume" >/dev/null 2>&1; then
    echo "refusing to use existing development volume $volume" >&2
    exit 1
  fi
done
sh "$bundle/dev" "$state" init
state=$(CDPATH= cd -- "$state" && pwd)
compose() {
  docker compose --project-name hearsay-dev --project-directory "$state" \
    --env-file "$state/.env" -f "$state/compose.yaml" "$@"
}
finish() {
  result=$?
  if [ "$result" -ne 0 ]; then
    compose ps -a || true
    compose logs --no-color || true
  fi
  sh "$bundle/dev" "$state" down || true
  exit "$result"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
umask 077
secret() { head -c 32 /dev/urandom | od -An -tx1 | tr -d '[:space:]'; }
password=$(secret)
assistant=$(secret)
sed -e "s|^POSTGRES_PASSWORD=$|POSTGRES_PASSWORD=$password|" \
  -e "s|^HEARSAY_DATABASE_URL=$|HEARSAY_DATABASE_URL=postgres://hearsay:$password@postgres:5432/hearsay?sslmode=disable|" \
  -e "s|^HEARSAY_CONTROL_TOKEN=$|HEARSAY_CONTROL_TOKEN=$(secret)|" \
  -e "s|^HEARSAY_OPERATOR_TOKEN=$|HEARSAY_OPERATOR_TOKEN=$(secret)|" \
  -e "s|^HEARSAY_ASSISTANT_TOKEN=$|HEARSAY_ASSISTANT_TOKEN=$assistant|" \
  -e 's|^ANTHROPIC_API_KEY=$|ANTHROPIC_API_KEY=unused-in-storage-test|' \
  -e 's|^HEARSAY_JEV_API_KEY=$|HEARSAY_JEV_API_KEY=unused-in-storage-test|' \
  "$state/.env" > "$state/.env.ready"
mv "$state/.env.ready" "$state/.env"
sh "$bundle/dev" "$state" up
compose exec -T postgres psql -U hearsay -v ON_ERROR_STOP=1 -c \
  "CREATE TABLE deployment_recovery_marker (value text PRIMARY KEY); INSERT INTO deployment_recovery_marker VALUES ('retained');"
compose stop distiller assert-worker postgres
compose exec -T connectors wget -q -O - \
  --header "Authorization: Bearer $assistant" --header 'Idempotency-Key: dev-retained-recovery' \
  --post-data '{"on_behalf_of":"operator","session":"dev-retained","kind":"agent_session","phase":"start","started_at":"2026-09-23T17:00:00Z","time":"2026-09-23T17:00:00Z"}' \
  http://127.0.0.1:8081/hooks/agent-sessions > "$state/accepted.json"
receipt=$(jq -er '.receipt.id' "$state/accepted.json")
sequence=$(jq -er '.receipt.sequence' "$state/accepted.json")
compose exec -T api hearsay window-status > "$state/window-before.json"
jq -e '.backlog.pending > 0' "$state/window-before.json" >/dev/null
compose kill -s SIGKILL connectors
sh "$bundle/dev" "$state" down
docker volume inspect hearsay-dev_pgdata hearsay-dev-inbox >/dev/null
sh "$bundle/dev" "$state" up
compose exec -T connectors wget -q -O - --header "Authorization: Bearer $assistant" \
  "http://127.0.0.1:8081/hooks/agent-sessions/receipts/$receipt" > "$state/recovered.json"
jq -e --arg id "$receipt" --argjson seq "$sequence" \
  '.receipt.id == $id and .receipt.sequence == $seq and (.status == "pending" or .status == "retryable" or .status == "committed")' \
  "$state/recovered.json" >/dev/null
[ "$(compose exec -T postgres psql -U hearsay -Atc 'SELECT value FROM deployment_recovery_marker')" = retained ]
if compose run --rm --no-deps connectors > "$state/second-owner.txt" 2>&1; then
  echo "a second inbox owner started" >&2
  exit 1
fi
grep -q 'one writer required' "$state/second-owner.txt"
compose exec -T api hearsay window-status > "$state/window-after.json"
echo "development recovery: same receipt and sequence, PostgreSQL marker, and exclusive owner verified"
