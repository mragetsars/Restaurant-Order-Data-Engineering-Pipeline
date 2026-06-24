#!/usr/bin/env bash
set -euo pipefail
# Stop the local Kafka broker. Use --volumes to also remove Docker volumes.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

if [[ "${1:-}" == "--volumes" ]]; then
  run_docker_compose down --volumes
elif [[ $# -eq 0 ]]; then
  run_docker_compose down
else
  die "Usage: scripts/stop_kafka.sh [--volumes]"
fi
