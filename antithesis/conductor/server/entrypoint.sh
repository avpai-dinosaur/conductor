#!/bin/bash
# Conductor server entrypoint for Antithesis.
#
# The server exits with status 1 when it fails to start, for example when Postgres is unreachable
# (Flyway runs first), and Antithesis restarts a killed container while Postgres may itself be down.
# So, as a supervisor would, this starts the JVM again after a status-1 exit. Any other exit (a crash
# such as SIGSEGV or SIGABRT, or a kill) is final: the container exits with that status, so it is
# reported. The container has no restart policy: kills and stops take the whole container down,
# this script included. TERM and INT are passed on to the JVM.
set -u
: "${JAVA_OPTS:=-Xms256m -Xmx768m}"
child=""
on_signal() {
    if [ -n "$child" ]; then
        kill -TERM "$child" 2>/dev/null
        wait "$child"
    fi
    exit 143
}
trap on_signal TERM INT
while true; do
    until pg_isready -q -h "${POSTGRES_HOST:-postgres}" -p 5432; do
        echo "entrypoint: waiting for postgres"
        sleep 1
    done
    java ${JAVA_OPTS} \
        -Dpolyglot.engine.WarnInterpreterOnly=false \
        -Dsun.net.inetaddr.ttl=1 -Dsun.net.inetaddr.negative.ttl=1 \
        -Dlog4j2.configurationFile=/opt/conductor/log4j2.xml \
        -DCONDUCTOR_CONFIG_FILE=/opt/conductor/conductor.properties \
        -cp "/opt/conductor/app/*:/opt/conductor/lib/*" \
        com.netflix.conductor.Conductor &
    child=$!
    wait "$child"
    code=$?
    child=""
    if [ "$code" -ne 1 ]; then
        echo "entrypoint: conductor exited with status $code"
        exit "$code"
    fi
    echo "entrypoint: conductor failed to start (status 1); starting it again"
    sleep 1
done
