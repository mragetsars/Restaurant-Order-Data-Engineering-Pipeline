#!/usr/bin/env bash
set -euo pipefail
# Remove generated outputs, Spark checkpoints, and local caches.
# Default mode preserves the committed reference summary.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

REMOVE_REFERENCE=0
if [[ "${1:-}" == "--all" ]]; then
  REMOVE_REFERENCE=1
elif [[ $# -gt 0 ]]; then
  die "Usage: scripts/clean_outputs.sh [--all]"
fi

echo "Cleaning generated runtime artifacts..."
rm -rf \
  checkpoints \
  metastore_db \
  spark-warehouse \
  derby.log \
  .pytest_cache \
  __pycache__ \
  src/__pycache__ \
  tests/__pycache__ \
  producer/__pycache__ \
  outputs/batch \
  outputs/streaming \
  outputs/tmp \
  outputs/generated_reference_batch_summary.json \
  outputs/validation_test_run.log

find . -name '*.pyc' -delete
find . -name '*.crc' -delete

if [[ "$REMOVE_REFERENCE" -eq 1 ]]; then
  rm -rf outputs
  echo "Removed the entire outputs/ directory, including committed reference summaries."
else
  mkdir -p outputs
  echo "Preserved outputs/reference_batch_summary.json if present."
fi
