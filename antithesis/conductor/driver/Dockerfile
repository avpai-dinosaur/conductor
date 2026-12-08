# syntax=docker/dockerfile:1
# The workload driver. Build context: antithesis/conductor (see ../config/docker-compose.yaml).

FROM debian:trixie-slim AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-25-jdk-headless maven ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY driver/pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -q -B dependency:go-offline
COPY driver/src src
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package \
    && mkdir -p /opt/driver \
    && cp target/conductor-workload.jar target/lib/*.jar /opt/driver/

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-25-jre-headless ca-certificates curl jq \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/driver /opt/driver
# Antithesis instruments and catalogs the driver's jars too, and injects its own jars beside them.
RUN mkdir -p /opt/antithesis && ln -s /opt/driver /opt/antithesis/catalog
COPY driver/first_start_workload driver/serial_driver_wait /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/*
CMD ["java", "--enable-native-access=ALL-UNNAMED", "-Xmx512m", "-cp", "/opt/driver/*", "org.conductoross.antithesis.Main"]
