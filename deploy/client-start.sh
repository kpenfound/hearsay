#!/bin/sh
set -eu

trap 'exit 130' INT
trap 'exit 143' TERM
attempt=0
until timeout 2 hearsay window-status --log-level error >/dev/null; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 30 ]; then
    echo "private control unavailable during client startup" >&2
    exit 1
  fi
  sleep 1
done
exec hearsay "$@"
