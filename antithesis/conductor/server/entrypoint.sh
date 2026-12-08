#!/bin/sh
# Conductor server entrypoint for Antithesis.
#
# The server exits at startup when it can't reach Postgres (Flyway runs first), and Antithesis
# restarts a killed container while Postgres may itself be down. So, as a supervisor would, this
# restarts the JVM when it fails to *start*. Once the server has answered a health check, an exit
# is final: the container exits with the JVM's status, so a crash at run time is still reported.
# The container has no restart policy; kills and stops take the whole container down, this loop
# included. TERM and INT are passed on to the JVM.
set -u
: "${JAVA_OPTS:=-Xms256m -Xmx768m}"
child=0
trap 'kill -TERM "$child" 2>/dev/null; wait "$child"; exit 143' TERM INT
while true; do
    until pg_isready -q -h "${POSTGRES_HOST:-postgres}" -p 5432; do
        echo "entrypoint: waiting for postgres"
        sleep 1
    done
    rm -f /tmp/conductor-started
    java ${JAVA_OPTS} \
        -Dpolyglot.engine.WarnInterpreterOnly=false \
        -Dsun.net.inetaddr.ttl=1 -Dsun.net.inetaddr.negative.ttl=1 \
        -Dlog4j2.configurationFile=/opt/conductor/log4j2.xml \
        -DCONDUCTOR_CONFIG_FILE=/opt/conductor/conductor.properties \
        -cp "/opt/conductor/app/*:/opt/conductor/lib/*" \
        com.netflix.conductor.Conductor &
    child=$!
    (
        until curl -sf -o /dev/null http://127.0.0.1:8080/health; do
            kill -0 "$child" 2>/dev/null || exit 0
            sleep 1
        done
        touch /tmp/conductor-started
    ) &
    wait "$child"
    code=$?
    if [ -f /tmp/conductor-started ]; then
        echo "entrypoint: conductor exited with status $code after it started"
        exit "$code"
    fi
    echo "entrypoint: conductor exited with status $code during startup; starting it again"
    sleep 1
done
