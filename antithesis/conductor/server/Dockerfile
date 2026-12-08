# syntax=docker/dockerfile:1
#
# Conductor server for Antithesis: built from this checkout, run from a flat classpath so that
# Antithesis can instrument and catalog Conductor's own jars (not the Spring Boot fat jar).
#
# Build context: the repository root (see ../config/docker-compose.yaml).

FROM debian:trixie-slim AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-25-jdk-headless ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /conductor
COPY . .
# The Gradle cache mount keeps the wrapper distribution and dependencies between builds.
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew :conductor-server:bootJar -x test -x spotlessCheck -x spotlessApply \
        --no-daemon --no-parallel -Dorg.gradle.jvmargs=-Xmx2g
# Explode the boot jar: the Conductor jars this deployment runs go to /opt/conductor/app
# (instrumented), everything else to /opt/conductor/lib (not instrumented).
RUN set -eux; \
    java -Djarmode=tools -jar server/build/libs/conductor-server-*-boot.jar extract --destination /tmp/extract; \
    mkdir -p /opt/conductor/app /opt/conductor/lib; \
    mv /tmp/extract/conductor-server-*-boot.jar /opt/conductor/app/conductor-server.jar; \
    for j in /tmp/extract/lib/*.jar; do \
      case "$(basename "$j")" in \
        conductor-core-*|conductor-common-*|conductor-postgres-persistence-*|conductor-rest-*) \
          mv "$j" /opt/conductor/app/ ;; \
        *) mv "$j" /opt/conductor/lib/ ;; \
      esac; \
    done; \
    ls /opt/conductor/app

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-25-jre-headless ca-certificates \
        curl jq postgresql-client procps iproute2 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/conductor /opt/conductor
# Antithesis instruments and catalogs every jar here, and injects its own jars beside them, so
# the server starts with this directory on its classpath, never with `java -jar`.
RUN mkdir -p /opt/antithesis && ln -s /opt/conductor/app /opt/antithesis/catalog
COPY antithesis/conductor/server/conductor.properties /opt/conductor/conductor.properties
COPY antithesis/conductor/server/log4j2.xml /opt/conductor/log4j2.xml
COPY antithesis/conductor/server/entrypoint.sh /opt/conductor/entrypoint.sh
RUN chmod 755 /opt/conductor/entrypoint.sh
EXPOSE 8080
CMD ["/opt/conductor/entrypoint.sh"]
