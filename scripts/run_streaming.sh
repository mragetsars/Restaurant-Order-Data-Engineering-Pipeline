#!/usr/bin/env bash
set -euo pipefail
# Run Q3 Spark Structured Streaming over validated Kafka orders.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command spark-submit
JARS="$(find "$ROOT_DIR/jars" -name '*.jar' | sort | paste -sd, -)"
[[ -n "$JARS" ]] || die "No Spark Kafka connector JARs found under jars/."
ensure_dir "${CHECKPOINT_DIR:-checkpoints/q3_streaming}"

spark-submit \
  --master "${SPARK_MASTER:-local[*]}" \
  --jars "$JARS" \
  src/q3_streaming_processing.py \
  --bootstrap-servers "${KAFKA_BROKER:-localhost:9092}" \
  --input-topic "${STREAM_INPUT_TOPIC:-restaurant.valid}" \
  --fraud-topic "${FRAUD_TOPIC:-restaurant.fraud_alerts}" \
  --revenue-topic "${REVENUE_TOPIC:-restaurant.analytics.cuisine_revenue}" \
  --aov-topic "${AOV_TOPIC:-restaurant.analytics.cuisine_aov}" \
  --checkpoint-dir "${CHECKPOINT_DIR:-checkpoints/q3_streaming}" \
  "$@"
