#!/bin/bash
# The local loop: runs the workload with JaCoCo coverage and local SDK output, then collects the
# driver's and both servers' assertion output, logs and coverage into a fresh directory.
#
#   scripts/local-run.sh [SECONDS] [EVENTUALLY_AFTER_SECONDS]
#
# SECONDS (default 300) is how long the workload runs. With EVENTUALLY_AFTER_SECONDS, the driver
# runs its eventually after that many seconds of workload and exits; otherwise the eventually is
# off. Output goes to /tmp/conductor-antithesis-local/<timestamp>/.
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
seconds="${1:-300}"
after="${2:-}"
out="/tmp/conductor-antithesis-local/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$out"

# JaCoCo's agent and CLI, outside the config directory.
jv=0.8.14
mkdir -p "$here/local/jacoco"
[ -f "$here/local/jacoco/jacocoagent.jar" ] || curl -sfL -o "$here/local/jacoco/jacocoagent.jar" \
    "https://repo1.maven.org/maven2/org/jacoco/org.jacoco.agent/$jv/org.jacoco.agent-$jv-runtime.jar"
[ -f "$here/local/jacoco/jacococli.jar" ] || curl -sfL -o "$here/local/jacoco/jacococli.jar" \
    "https://repo1.maven.org/maven2/org/jacoco/org.jacoco.cli/$jv/org.jacoco.cli-$jv-nodeps.jar"

dc() {
    docker compose -p conductor-local -f "$here/config/docker-compose.yaml" \
        -f "$here/local/docker-compose.coverage.yaml" "$@"
}
if [ -n "$after" ]; then
    export EVENTUALLY_DISABLED= EVENTUALLY_AFTER_SECONDS="$after"
else
    export EVENTUALLY_DISABLED=1 EVENTUALLY_AFTER_SECONDS=
fi

dc down -v --remove-orphans >/dev/null 2>&1 || true
dc up -d
dc exec -T driver /opt/antithesis/test/v1/main/first_start_workload
echo "waiting for setup complete"
timeout 600 sh -c "until docker exec driver grep -qs antithesis_setup /tmp/sdk.jsonl; do sleep 5; done"
echo "setup complete; running the workload for ${seconds}s"
end=$((SECONDS + seconds))
while [ $SECONDS -lt $end ]; do
    if [ -n "$after" ] && [ "$(docker inspect -f '{{.State.Running}}' driver)" = false ]; then
        echo "driver exited"
        break
    fi
    sleep 5
done

for s in conductor1 conductor2; do
    dc exec -T "$s" sh -c 'jq --version >/dev/null && psql --version >/dev/null && curl --version >/dev/null' \
        || echo "debug tools missing in $s"
done
dc stop -t 30
dc cp driver:/tmp/sdk.jsonl "$out/sdk-driver.jsonl" || true
for s in conductor1 conductor2; do
    dc cp "$s:/coverage/$s/sdk.jsonl" "$out/sdk-$s.jsonl" || true
    dc cp "$s:/coverage/$s/jacoco.exec" "$out/jacoco-$s.exec" || true
done
dc logs --no-color driver > "$out/driver.log" 2>&1 || true
dc logs --no-color conductor1 > "$out/conductor1.log" 2>&1 || true
dc logs --no-color conductor2 > "$out/conductor2.log" 2>&1 || true
dc ps -a > "$out/ps.txt"
dc down -v >/dev/null 2>&1 || true
echo "output in $out"

echo "--- assertions that would fail in a run:"
jq -rs '[.[].antithesis_assert // empty] | group_by(.message)[]
  | select(if .[0].assert_type == "sometimes" then any(.hit and .condition) | not
           else any(.hit and (.condition | not)) or (.[0].must_hit and (any(.hit) | not)) end)
  | "\(.[0].display_type)\t\(.[0].message)"' "$out"/sdk*.jsonl || true
