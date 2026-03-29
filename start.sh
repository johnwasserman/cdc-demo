#!/usr/bin/env bash
# start.sh — Start or resume the Shipper demo stack.
#
# Safe to run after outages, reboots, or explicit stops.
# CDC connector, Flink jobs, and Kafka topic configs are unaffected.
#
# Usage:
#   bash start.sh

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

# ─── Load .env if present ─────────────────────────────────────────────────────
if [[ -f "${SCRIPT_DIR}/.env" ]]; then
  set -a
  # shellcheck source=.env
  source "${SCRIPT_DIR}/.env"
  set +a
fi

# ─── Interactive prompting ─────────────────────────────────────────────────────
prompt_and_save() {
  local var="$1" label="$2" secret="${3:-false}"
  if [[ -z "${!var:-}" ]]; then
    echo ""
    echo "  Missing: ${label}"
    if [[ "$secret" == "true" ]]; then
      read -rsp "  Enter value (hidden): " val; echo
    else
      read -rp  "  Enter value: " val
    fi
    export "${var}=${val}"
    if [[ -f "${SCRIPT_DIR}/.env" ]]; then
      echo "${var}=${val}" >> "${SCRIPT_DIR}/.env"
    else
      echo "${var}=${val}" > "${SCRIPT_DIR}/.env"
    fi
    echo "  Saved to .env."
  fi
}

# ─── Preflight: license.env ────────────────────────────────────────────────────
if [[ ! -f "${SCRIPT_DIR}/license.env" ]]; then
  echo ""
  echo "  ✗ license.env not found."
  echo ""
  echo "  Create it with your ShadowTraffic license key:"
  echo "    SHADOWTRAFFIC_LICENSE=<your-license-key>"
  echo ""
  echo "  You can get a license at: https://shadowtraffic.io"
  echo ""
  exit 1
fi

# ─── Preflight: Postgres connection variables ──────────────────────────────────
echo ""
echo "Checking Postgres configuration..."

prompt_and_save "PG_HOST"     "Postgres hostname (e.g. my-db.abc123.us-west-2.rds.amazonaws.com)"
prompt_and_save "PG_PORT"     "Postgres port (default 5432)"
prompt_and_save "PG_USER"     "Postgres username"
prompt_and_save "PG_PASSWORD" "Postgres password" "true"
prompt_and_save "PG_DB"       "Postgres database name (default: shipper)"

# Verify none are still empty
MISSING=0
for var in PG_HOST PG_PORT PG_USER PG_PASSWORD PG_DB; do
  if [[ -z "${!var:-}" ]]; then
    echo "  ✗ ${var} is still empty"
    MISSING=1
  else
    echo "  ✓ ${var}"
  fi
done

if [[ "${MISSING}" -eq 1 ]]; then
  echo ""
  echo "  One or more required Postgres variables are empty. Edit .env and re-run."
  exit 1
fi

# ─── Check Docker is running ──────────────────────────────────────────────────
if ! docker info > /dev/null 2>&1; then
  echo ""
  echo "  ✗ Docker is not running. Start Docker Desktop and try again."
  echo ""
  exit 1
fi

echo ""
echo "Starting Shipper demo stack..."
docker compose up -d

echo ""
echo "Services:"
docker compose ps
