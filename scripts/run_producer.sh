#!/usr/bin/env bash
set -euo pipefail
# Run the Kafka order-event producer.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command python
CSV_PATH="${RESTAURANT_CSV:-data/zomato.csv}"
ensure_file "$CSV_PATH"

KAFKA_BROKER="${KAFKA_BROKER:-localhost:9092}" \
KAFKA_TOPIC="${KAFKA_TOPIC:-${ORDER_TOPIC:-restaurant.order}}" \
RESTAURANT_CSV="$CSV_PATH" \
python producer/restaurant_order_producer.py
