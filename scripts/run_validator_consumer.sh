#!/usr/bin/env bash
set -euo pipefail
# Run Q2 Kafka validator consumer.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command python
PYTHONPATH="$ROOT_DIR/src:${PYTHONPATH:-}" python src/q2_validator_consumer.py \
  --bootstrap-servers "${KAFKA_BROKER:-localhost:9092}" \
  --input-topic "${ORDER_TOPIC:-restaurant.order}" \
  --valid-topic "${VALID_TOPIC:-restaurant.valid}" \
  --error-topic "${ERROR_TOPIC:-restaurant.error_log}" \
  "$@"
