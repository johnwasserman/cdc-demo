#!/usr/bin/env bash
# trim.sh — Rolling 72-hour retention for the Shipper demo dataset.
#
# Runs every 6 hours against the RDS instance, deleting records older than
# 72 hours from orders, customers, and packages. Retailers are a fixed
# 500-row seed and are never trimmed.
#
# Running every 6 hours means the dataset always reflects the last 3 days of
# activity — fresh for demos without ever growing unbounded.
#
# Environment variables (injected by Docker Compose via .env):
#   PG_HOST, PG_PORT, PG_USER, PG_PASSWORD, PG_DB

set -euo pipefail

: "${PG_HOST:?PG_HOST must be set}"
: "${PG_PORT:=5432}"
: "${PG_USER:?PG_USER must be set}"
: "${PG_PASSWORD:?PG_PASSWORD must be set}"
: "${PG_DB:?PG_DB must be set}"

export PGPASSWORD="${PG_PASSWORD}"

PSQL="psql -h ${PG_HOST} -p ${PG_PORT} -U ${PG_USER} -d ${PG_DB} --no-password -At"

RETENTION_HOURS=72
TRIM_INTERVAL_SECONDS=21600   # 6 hours

log() {
  echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] $*"
}

wait_for_postgres() {
  log "Waiting for Postgres at ${PG_HOST}:${PG_PORT}..."
  until ${PSQL} -c "SELECT 1" > /dev/null 2>&1; do
    sleep 5
  done
  log "Postgres is ready."
}

count_rows() {
  local table="$1"
  ${PSQL} -c "SELECT COUNT(*) FROM ${table}" 2>/dev/null || echo "0"
}

run_trim() {
  log "===== Shipper trim run (>${RETENTION_HOURS}h retention) ====="

  # orders — delete anything older than 72 hours regardless of status
  local before_ord after_ord
  before_ord=$(count_rows "orders")
  ${PSQL} -c "
    DELETE FROM orders
    WHERE created_at < NOW() - INTERVAL '${RETENTION_HOURS} hours';
  " > /dev/null
  after_ord=$(count_rows "orders")
  log "orders:    ${before_ord} → ${after_ord} rows  (removed $((before_ord - after_ord)))"

  # customers — delete anything older than 72 hours
  local before_cust after_cust
  before_cust=$(count_rows "customers")
  ${PSQL} -c "
    DELETE FROM customers
    WHERE created_at < NOW() - INTERVAL '${RETENTION_HOURS} hours';
  " > /dev/null
  after_cust=$(count_rows "customers")
  log "customers: ${before_cust} → ${after_cust} rows  (removed $((before_cust - after_cust)))"

  # packages — delete anything older than 72 hours
  local before_pkg after_pkg
  before_pkg=$(count_rows "packages")
  ${PSQL} -c "
    DELETE FROM packages
    WHERE created_at < NOW() - INTERVAL '${RETENTION_HOURS} hours';
  " > /dev/null
  after_pkg=$(count_rows "packages")
  log "packages:  ${before_pkg} → ${after_pkg} rows  (removed $((before_pkg - after_pkg)))"

  log "===== Trim complete. Next run in $((TRIM_INTERVAL_SECONDS / 3600)) hours. ====="
}

wait_for_postgres

while true; do
  run_trim
  sleep ${TRIM_INTERVAL_SECONDS}
done
