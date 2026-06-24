#!/usr/bin/env bash
set -euo pipefail
# Inspect a Kafka topic from the bundled local Kafka container.
# Usage: scripts/inspect_topic.sh [topic] [max_messages]

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command docker

TOPIC="${1:-restaurant.valid}"
MAX_MESSAGES="${2:-5}"
BOOTSTRAP="${KAFKA_CONTAINER_BOOTSTRAP:-localhost:9092}"
CONTAINER="${KAFKA_CONTAINER_NAME:-restaurant-kafka}"

if [[ -t 0 ]]; then
  exec docker exec -it "$CONTAINER" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --from-beginning \
    --max-messages "$MAX_MESSAGES"
else
  exec docker exec -i "$CONTAINER" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --from-beginning \
    --max-messages "$MAX_MESSAGES"
fi
