#!/bin/sh
# Builds the workload's images: the instrumented Conductor server and the driver.
set -eu
cd "$(dirname "$0")/../config"
docker compose build conductor1 driver
