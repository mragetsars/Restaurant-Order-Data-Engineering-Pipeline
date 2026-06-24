#!/usr/bin/env bash
set -euo pipefail
# Dependency-light project verification. This does not require Kafka, Spark, Docker, or PostgreSQL.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command python
ensure_file "data/historical_data.json"
ensure_file "data/zomato.csv"
ensure_dir "outputs"

echo "[1/6] Running Q2 validation unit tests..."
python tests/test_validation.py | tee outputs/validation_test_run.log

echo "[2/6] Generating dependency-light Q3 reference summary..."
python tests/reference_batch_check.py data/historical_data.json | tee outputs/generated_reference_batch_summary.json

echo "[3/6] Comparing generated summary with committed reference summary..."
python - <<'PY'
import json
from pathlib import Path

reference_path = Path("outputs/reference_batch_summary.json")
generated_path = Path("outputs/generated_reference_batch_summary.json")

if not reference_path.exists():
    raise SystemExit("Missing committed reference summary: outputs/reference_batch_summary.json")

reference = json.loads(reference_path.read_text(encoding="utf-8"))
generated = json.loads(generated_path.read_text(encoding="utf-8"))

if reference != generated:
    print("Reference summary mismatch.")
    print(f"Reference: {reference_path}")
    print(f"Generated: {generated_path}")
    raise SystemExit(1)

print("Reference summary matches committed output.")
PY

echo "[4/6] Checking PostgreSQL loading script compatibility..."
python - <<'PY_SQL'
from pathlib import Path

sql_path = Path("sql/02_load_conceptual.sql")
text = sql_path.read_text(encoding="utf-8")
for line_number, line in enumerate(text.splitlines(), start=1):
    stripped = line.strip()
    if stripped.startswith("\\copy") and not stripped.endswith(";"):
        raise SystemExit(f"{sql_path}:{line_number}: psql \\copy must be kept on one physical line ending with semicolon")
print(r"PostgreSQL \copy command is psql-compatible.")
PY_SQL

echo "[5/6] Checking Python syntax..."
python -m py_compile producer/*.py src/*.py tests/*.py

echo "[6/6] Checking shell-script syntax..."
for script in scripts/*.sh; do
  bash -n "$script"
done

echo "Project smoke checks passed. Generated check artifacts are under outputs/."
