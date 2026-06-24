#!/usr/bin/env bash
set -euo pipefail
# Create the Kafka topics used by the pipeline.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command python
PYTHONPATH="$ROOT_DIR/src:${PYTHONPATH:-}" python src/kafka_admin_setup.py \
  --bootstrap-servers "${KAFKA_BROKER:-localhost:9092}" \
  "$@"
