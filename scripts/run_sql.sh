#!/usr/bin/env bash
set -euo pipefail
# Run the Q1 PostgreSQL schema, loading, and analytical SQL files.
# Usage: scripts/run_sql.sh <database-name-or-connection-string>
# You may also set DATABASE_URL in .env instead of passing an argument.

# shellcheck source=scripts/common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
cd "$ROOT_DIR"

require_command psql
DB_TARGET="${1:-${DATABASE_URL:-}}"
[[ -n "$DB_TARGET" ]] || die "Usage: scripts/run_sql.sh <database-name-or-connection-string> or set DATABASE_URL in .env"
ensure_file "data/zomato.csv"

psql "$DB_TARGET" -v ON_ERROR_STOP=1 -f sql/01_schema.sql
psql "$DB_TARGET" -v ON_ERROR_STOP=1 -f sql/02_load_conceptual.sql
psql "$DB_TARGET" -v ON_ERROR_STOP=1 -f sql/03_analytics_queries.sql
