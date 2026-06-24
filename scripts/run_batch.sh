#!/usr/bin/env bash
set -euo pipefail
# Run Q3 PySpark batch analytics and write reproducible outputs.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command spark-submit
INPUT_PATH="${HISTORICAL_DATA:-data/historical_data.json}"
OUTPUT_DIR="${BATCH_OUTPUT_DIR:-outputs/batch}"
ensure_file "$INPUT_PATH"
ensure_dir "$(dirname "$OUTPUT_DIR")"

spark-submit \
  --master "${SPARK_MASTER:-local[*]}" \
  src/q3_batch_processing.py \
  --input "$INPUT_PATH" \
  --output "$OUTPUT_DIR" \
  "$@"
