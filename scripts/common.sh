#!/usr/bin/env bash
# Shared helpers for repository scripts. Source this file; do not execute it directly.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
export ROOT_DIR
export PYTHONPATH="$ROOT_DIR/src:${PYTHONPATH:-}"

load_env_file() {
  local env_file="${ENV_FILE:-$ROOT_DIR/.env}"
  if [[ -f "$env_file" ]]; then
    set -a
    # shellcheck source=/dev/null
    source "$env_file"
    set +a
  fi
}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

require_command() {
  local command_name="$1"
  command -v "$command_name" >/dev/null 2>&1 || die "Required command not found: $command_name"
}

ensure_file() {
  local file_path="$1"
  [[ -f "$file_path" ]] || die "Required file not found: $file_path"
}

ensure_dir() {
  mkdir -p "$1"
}

run_docker_compose() {
  if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    docker compose "$@"
  elif command -v docker-compose >/dev/null 2>&1; then
    docker-compose "$@"
  else
    die "Docker Compose is required. Install Docker Compose v2 or docker-compose."
  fi
}

load_env_file
