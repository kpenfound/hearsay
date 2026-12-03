#!/bin/sh
set -eu

bundle=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ "$#" -lt 2 ]; then
  echo "usage: sh $0 STATE_DIRECTORY init|up|down|status|logs|reset [--discard-all-data]" >&2
  exit 2
fi
state=$1
action=$2
shift 2
if [ "$action" = reset ]; then
  [ "$#" -eq 1 ] && [ "$1" = --discard-all-data ] || {
    echo "reset requires --discard-all-data; it deletes both Postgres and inbox volumes" >&2
    exit 2
  }
else
  [ "$#" -eq 0 ] || { echo "unexpected arguments" >&2; exit 2; }
fi

case "$action" in
  init)
    [ ! -e "$state" ] || { echo "state directory already exists; keep its configuration and credentials" >&2; exit 1; }
    umask 077
    mkdir -p "$state"
    cp "$bundle/compose.yaml" "$state/compose.yaml"
    cp -R "$bundle/config" "$state/config"
    chmod -R a+rX "$state/config"
    sed -e 's|^HEARSAY_IMAGE=.*|HEARSAY_IMAGE=hearsay:dev|' \
      -e 's|^HEARSAY_DEPLOYMENT=.*|HEARSAY_DEPLOYMENT=dev|' \
      "$bundle/env.example" > "$state/.env"
    echo "Fill the required credentials in $state/.env before up. Keep this directory and both Docker volumes."
    exit
    ;;
  up|down|status|logs|reset) ;;
  *) echo "unknown action: $action" >&2; exit 2 ;;
esac

[ -f "$state/.env" ] && [ -f "$state/compose.yaml" ] || {
  echo "initialize the retained state directory first" >&2
  exit 1
}
state=$(CDPATH= cd -- "$state" && pwd)
export HEARSAY_IMAGE=hearsay:dev HEARSAY_DEPLOYMENT=dev
compose() {
  docker compose --project-name hearsay-dev --project-directory "$state" \
    --env-file "$state/.env" -f "$state/compose.yaml" "$@"
}
case "$action" in
  up)
    compose stop -t 60 api distiller assert-worker connectors
    cp "$bundle/compose.yaml" "$state/compose.yaml"
    loaded=$(docker load -q -i "$bundle/image.tar")
    image=$(printf '%s\n' "$loaded" | tail -n 1 | sed 's/^Loaded image[^:]*: //')
    docker tag "$image" hearsay:dev
    compose up -d --wait --wait-timeout 180
    ;;
  down) compose down --timeout 60 ;;
  status) compose ps -a ;;
  logs) compose logs --follow ;;
  reset) compose down --timeout 60 --volumes ;;
esac
