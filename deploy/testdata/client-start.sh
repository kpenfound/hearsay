#!/bin/sh
set -eu

script=$1
work=$(mktemp -d)
child=
finish() {
  if [ -n "$child" ]; then
    kill "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap finish EXIT
mkdir "$work/bin"
cat > "$work/bin/hearsay" <<'SH'
#!/bin/sh
set -eu
if [ "$1" = window-status ]; then
  touch "$CLIENT_TEST_STATE/attempted"
  test -f "$CLIENT_TEST_STATE/available"
else
  touch "$CLIENT_TEST_STATE/started"
  exec sleep 60
fi
SH
chmod 755 "$work/bin/hearsay"
PATH="$work/bin:$PATH"
export PATH
await_file() {
  count=0
  until [ -f "$1" ]; do
    count=$((count + 1))
    [ "$count" -lt 100 ] || { echo "missing startup evidence: $1" >&2; exit 1; }
    sleep 0.05
  done
}
for scenario in delayed-owner cancelled-startup; do
  CLIENT_TEST_STATE="$work/$scenario"
  export CLIENT_TEST_STATE
  mkdir "$CLIENT_TEST_STATE"
  sh "$script" api &
  child=$!
  await_file "$CLIENT_TEST_STATE/attempted"
  [ ! -f "$CLIENT_TEST_STATE/started" ]
  if [ "$scenario" = delayed-owner ]; then
    touch "$CLIENT_TEST_STATE/available"
    await_file "$CLIENT_TEST_STATE/started"
  fi
  kill -TERM "$child"
  result=0
  wait "$child" || result=$?
  child=
  [ "$result" -eq 143 ]
  if [ "$scenario" = cancelled-startup ]; then
    [ ! -f "$CLIENT_TEST_STATE/started" ]
  fi
  echo "$scenario: ok"
done
