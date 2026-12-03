#!/bin/sh
set -eu

guide=$1
client_start=$2
work=$(mktemp -d)
owner=
finish() {
  if [ -n "$owner" ]; then
    kill "$owner" 2>/dev/null || true
    wait "$owner" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap finish EXIT
fail() { echo "$*" >&2; exit 1; }

awk '
  /^```sh$/ { block = ""; inside = 1; next }
  /^```$/ { if (inside && block ~ /secret generic hearsay-control/) { printf "%s", block; found++ } inside = 0; next }
  inside { block = block $0 "\n" }
  END { exit found != 1 }
' "$guide" > "$work/documented.sh" || fail "the guide must have one control credential recipe"

cat > "$work/newline.sh" <<'SH'
umask 077
openssl rand -hex 32 > control-token
kubectl create secret generic hearsay-control --from-file=HEARSAY_CONTROL_TOKEN=control-token
rm control-token
SH

real_kubectl=$(command -v kubectl)
mkdir "$work/bin"
cat > "$work/bin/kubectl" <<SH
#!/bin/sh
set -eu
for file in *; do
  [ "\$(stat -c %a "\$file")" = 600 ] || { echo "credential file is not private" >&2; exit 1; }
done
exec "$real_kubectl" "\$@" --dry-run=client -o json > "$work/secret.json"
SH
chmod 755 "$work/bin/kubectl"

import_credential() {
  mkdir "$work/$1"
  (cd "$work/$1" && PATH="$work/bin:$PATH" sh -eu "$work/$1.sh")
  [ -z "$(ls -A "$work/$1")" ] || fail "$1: the recipe left its credential file behind"
  [ "$(jq -r '.metadata.name' "$work/secret.json")" = hearsay-control ] || fail "$1: wrong Secret name"
  credential=$(jq -jer '.data.HEARSAY_CONTROL_TOKEN | @base64d' "$work/secret.json"; printf x)
  credential=${credential%x}
}

start_owner() {
  mkdir -m 700 "$work/$1-inbox"
  HEARSAY_CONTROL_TOKEN=$credential HEARSAY_CONTROL_MODE=owner \
    HEARSAY_DATA_DIR="$work/$1-inbox" HEARSAY_DATA_RETAINED=true \
    hearsay connectors > "$work/$1-owner.log" 2>&1 &
  owner=$!
  count=0
  until wget -q -O /dev/null http://127.0.0.1:8081/healthz 2>/dev/null; do
    count=$((count + 1))
    if [ "$count" -ge 150 ] || ! kill -0 "$owner" 2>/dev/null; then
      cat "$work/$1-owner.log" >&2
      fail "$1: the owner did not start"
    fi
    sleep 0.2
  done
}

stop_owner() {
  kill "$owner"
  wait "$owner" 2>/dev/null || true
  owner=
}

as_client() {
  HEARSAY_CONTROL_TOKEN=$credential HEARSAY_CONTROL_MODE=client \
    HEARSAY_DATABASE_URL=postgres://unreachable.invalid/hearsay "$@"
}

import_credential documented
start_owner documented
as_client timeout 20 sh "$client_start" version > "$work/started" ||
  fail "documented: client startup did not complete"
[ -s "$work/started" ] || fail "documented: the client command did not run"
as_client hearsay window-status --log-level error > "$work/status.json" ||
  fail "documented: the client cannot use the imported credential"
jq -e '.backlog.pending == 0' "$work/status.json" > /dev/null
stop_owner
echo "documented recipe: client connected and started without Postgres"

import_credential newline
start_owner newline
if as_client hearsay window-status --log-level error > /dev/null 2> "$work/refused"; then
  fail "newline: a newline-terminated credential was accepted"
fi
grep -q 'invalid header field value for "Authorization"' "$work/refused" || {
  cat "$work/refused" >&2
  fail "newline: the client failed for another reason"
}
if as_client timeout 5 sh "$client_start" version > "$work/unexpected" 2>/dev/null; then
  fail "newline: client startup completed"
fi
[ ! -s "$work/unexpected" ] || fail "newline: the client command ran"
stop_owner
echo "newline-terminated credential: refused by the real client"
