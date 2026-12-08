#!/bin/bash
# Builds, validates and launches the workload on Antithesis.
#
#   scripts/launch.sh MAX_COMPUTE_HOURS [DESCRIPTION]
#
# Check the task's compute budget before each launch.
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
hours="${1:?usage: launch.sh MAX_COMPUTE_HOURS [DESCRIPTION]}"
desc="${2:-conductor workload}"
"$here/scripts/build.sh"
snouty validate "$here/config"
snouty launch \
    --launcher basic_test \
    --config "$here/config" \
    --test-name conductor-workload \
    --description "$desc" \
    --max-compute-hours "$hours" \
    --fault-tolerance high_availability \
    --fault-exclusions '^driver$' \
    --param attrs.workload=conductor \
    --param attrs.sut_version="$(git -C "$here" rev-parse --short HEAD)" \
    --param attrs.plugin_version=0.2.4
