#!/bin/bash
# Runs one reproducer against a single Conductor server on Postgres, built from this checkout (the
# workload's server image), with no faults.
#
#   run.sh SCRIPT [ARGS...]      e.g.  run.sh retry_race.py 20      run.sh polldata_lock.sh
#
# Python reproducers run in a python:3.13-slim container on the stack's network; shell reproducers
# run on the host and use `docker exec` (they need jq). The stack is left running for the next
# script; remove it with:  docker compose -p conductor-repro -f ../config/docker-compose.yaml down -v
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
script="${1:?usage: run.sh SCRIPT [ARGS...]}"; shift
dc() { docker compose -p conductor-repro -f "$here/../config/docker-compose.yaml" "$@"; }

docker image inspect conductor-antithesis-server:latest >/dev/null 2>&1 \
    || dc build conductor1
dc up -d postgres conductor1
echo "waiting for conductor1"
until docker exec conductor1 curl -sf localhost:8080/health >/dev/null 2>&1; do sleep 2; done

case "$script" in
    *.py) docker run --rm --network conductor-repro_default -v "$here:/repro:ro" python:3.13-slim \
              python -I "/repro/$script" http://conductor1:8080 "$@" ;;
    *.sh) "$here/$script" "$@" ;;
    *) echo "unknown script $script" >&2; exit 2 ;;
esac
