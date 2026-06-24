#!/usr/bin/env bash
set -euo pipefail
# Start the local Kafka broker and create the project topics.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

run_docker_compose up -d kafka
"$ROOT_DIR/scripts/create_topics.sh"
