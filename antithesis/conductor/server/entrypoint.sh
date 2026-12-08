#!/bin/sh
# Conductor server entrypoint for Antithesis. Waits for Postgres, since the server exits at startup
# when it can't reach it and the container has no restart policy, then `exec`s the JVM so that it
# is the container's main process and receives the stop signal itself.
set -e
until pg_isready -q -h "${POSTGRES_HOST:-postgres}" -p 5432; do
    echo "entrypoint: waiting for postgres"
    sleep 1
done
: "${JAVA_OPTS:=-Xms256m -Xmx768m}"
exec java ${JAVA_OPTS} \
    -Dpolyglot.engine.WarnInterpreterOnly=false \
    -Dsun.net.inetaddr.ttl=1 -Dsun.net.inetaddr.negative.ttl=1 \
    -Dlog4j2.configurationFile=/opt/conductor/log4j2.xml \
    -DCONDUCTOR_CONFIG_FILE=/opt/conductor/conductor.properties \
    -cp "/opt/conductor/app/*:/opt/conductor/lib/*" \
    com.netflix.conductor.Conductor
