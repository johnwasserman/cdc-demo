#!/usr/bin/env bash
# deploy-cdc.sh — Deploy the Shipper CDC connector to Confluent Cloud and
#                 configure size-based retention on all four CDC topics.
#
# Prerequisites:
#   1. Confluent CLI installed  (brew install confluentinc/tap/cli)
#   2. Fill in all required vars in .env  (see .env.example)
#   3. RDS logical replication enabled and instance rebooted
#   4. bash start.sh already run once  (so init.sql has created shipper_pub)
#
# Usage:
#   bash deploy-cdc.sh
#
# Run once to set up CDC; safe to re-run (connector update is idempotent).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ─── Load .env if present ─────────────────────────────────────────────────────
if [[ -f "${SCRIPT_DIR}/.env" ]]; then
  set -a
  # shellcheck source=.env
  source "${SCRIPT_DIR}/.env"
  set +a
fi

log() { echo "[$(date '+%H:%M:%S')] $*"; }

# ─── Interactive prompting ─────────────────────────────────────────────────────
# If a required variable is missing, prompt for it and write it back to .env.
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
    # Append to .env so the value is remembered next run
    if [[ -f "${SCRIPT_DIR}/.env" ]]; then
      echo "${var}=${val}" >> "${SCRIPT_DIR}/.env"
    else
      echo "${var}=${val}" > "${SCRIPT_DIR}/.env"
    fi
    echo "  Saved to .env."
  fi
}

# ─── Preflight: check / prompt for all required variables ─────────────────────
echo ""
echo "Checking configuration..."

prompt_and_save "PG_HOST"              "Postgres hostname (e.g. my-db.abc123.us-west-2.rds.amazonaws.com)"
prompt_and_save "PG_PORT"             "Postgres port (default 5432)"
prompt_and_save "PG_USER"             "Postgres username"
prompt_and_save "PG_PASSWORD"         "Postgres password" "true"
prompt_and_save "CC_ENV_ID"           "Confluent Cloud environment ID (env-XXXXXX)"
prompt_and_save "CC_CLUSTER_ID"       "Confluent Cloud cluster ID (lkc-XXXXXX)"
prompt_and_save "CC_API_KEY"          "Confluent Cloud API key"
prompt_and_save "CC_API_SECRET"       "Confluent Cloud API secret" "true"
prompt_and_save "CC_SERVICE_ACCOUNT_ID" "Confluent connector service account ID (sa-XXXXXX)"
prompt_and_save "CC_KAFKA_ENDPOINT"   "Kafka bootstrap endpoint (lkc-XXXXXX.<region>.aws.private.confluent.cloud:9092)"
prompt_and_save "CC_KAFKA_REGION"     "Kafka region (e.g. us-west-2)"

# Verify none are still empty after prompting
MISSING=0
for var in PG_HOST PG_PORT PG_USER PG_PASSWORD \
           CC_ENV_ID CC_CLUSTER_ID CC_API_KEY CC_API_SECRET \
           CC_SERVICE_ACCOUNT_ID CC_KAFKA_ENDPOINT CC_KAFKA_REGION; do
  if [[ -z "${!var:-}" ]]; then
    echo "  ✗ ${var} is still empty"
    MISSING=1
  else
    echo "  ✓ ${var}"
  fi
done

if [[ "${MISSING}" -eq 1 ]]; then
  echo ""
  echo "  One or more required variables are empty. Edit .env and re-run."
  exit 1
fi

# Check Confluent CLI is installed
if ! command -v confluent &>/dev/null; then
  echo ""
  echo "  ✗ Confluent CLI not found."
  echo ""
  echo "  Install it with:"
  echo "    brew install confluentinc/tap/cli"
  echo "  or: https://docs.confluent.io/confluent-cli/current/install.html"
  echo ""
  exit 1
fi

echo ""
log "All checks passed — proceeding with deployment."

# ─── 1. Ensure logged in to Confluent Cloud ───────────────────────────────────
log "Checking Confluent Cloud login..."
if ! confluent kafka cluster list --environment "${CC_ENV_ID}" > /dev/null 2>&1; then
  log "Session expired or not logged in — running 'confluent login'..."
  confluent login --save
fi

# ─── 2. Target the right environment and cluster ──────────────────────────────
log "Setting Confluent Cloud context..."
confluent environment use "${CC_ENV_ID}"
confluent kafka cluster use "${CC_CLUSTER_ID}"

# ─── 3. Grant ACLs to the connector service account ──────────────────────────
# The connector authenticates to Kafka via SERVICE_ACCOUNT and needs topic +
# cluster-level ACLs. These commands are idempotent — safe to re-run.
log "Granting ACLs to ${CC_SERVICE_ACCOUNT_ID} on ${CC_CLUSTER_ID}..."
confluent kafka acl create --allow --service-account "${CC_SERVICE_ACCOUNT_ID}" \
  --operations describe,create,write,read --topic "shipper" --prefix 2>/dev/null || true
confluent kafka acl create --allow --service-account "${CC_SERVICE_ACCOUNT_ID}" \
  --operations describe,create --cluster-scope 2>/dev/null || true
log "ACLs applied."

# ─── 4. Inject credentials into connector.json and deploy ────────────────────
# connector.json uses __PLACEHOLDER__ strings; Python replaces them at runtime
# so no secrets are ever committed to the file.
log "Injecting credentials into connector config..."
TMPDIR_DEPLOY="$(mktemp -d)"
CONNECTOR_TMP="${TMPDIR_DEPLOY}/connector.json"
trap 'rm -rf "${TMPDIR_DEPLOY}"' EXIT

python3 - <<PYEOF
import json, os

with open("${SCRIPT_DIR}/connector.json") as f:
    cfg = json.load(f)

cfg["config"]["database.hostname"]        = os.environ["PG_HOST"]
cfg["config"]["database.port"]            = os.environ.get("PG_PORT", "5432")
cfg["config"]["database.user"]            = os.environ["PG_USER"]
cfg["config"]["database.password"]        = os.environ["PG_PASSWORD"]
cfg["config"]["kafka.service.account.id"] = os.environ["CC_SERVICE_ACCOUNT_ID"]
cfg["config"]["kafka.endpoint"]           = os.environ["CC_KAFKA_ENDPOINT"]
cfg["config"]["kafka.region"]             = os.environ["CC_KAFKA_REGION"]

with open("${CONNECTOR_TMP}", "w") as f:
    json.dump(cfg, f, indent=2)

print("  Connector config written to temp file.")
PYEOF

log "Deploying shipper-postgres-cdc connector..."
if confluent connect cluster list 2>/dev/null | grep -q "shipper-postgres-cdc"; then
  log "Connector already exists — updating config..."
  CONNECTOR_ID=$(confluent connect cluster list -o json | \
    python3 -c "import sys,json; [print(c['id']) for c in json.load(sys.stdin) if c['name']=='shipper-postgres-cdc']")
  confluent connect cluster update "${CONNECTOR_ID}" --config-file "${CONNECTOR_TMP}"
else
  confluent connect cluster create --config-file "${CONNECTOR_TMP}"
fi
log "Connector deployed."

# ─── 5. Set size-based retention on all four CDC topics ──────────────────────
# Budget: 1500 GB total. Postgres data < 33 GB (72-hour rolling window at 11 GB/day).
# 350 GB per topic × 4 topics = 1400 GB max CDC storage.
# retention.ms=-1  → no time-based expiry; size cap is the only constraint.

RETENTION_BYTES=375809638400   # 350 GB in bytes

log "Configuring topic retention (${RETENTION_BYTES} bytes = 350 GB per topic)..."

for TOPIC in \
  "shipper.public.retailers" \
  "shipper.public.customers" \
  "shipper.public.packages" \
  "shipper.public.orders"; do

  log "  → ${TOPIC}"
  confluent kafka topic update "${TOPIC}" \
    --config "retention.bytes=${RETENTION_BYTES}" \
    --config "retention.ms=-1" 2>/dev/null || \
    log "  (topic not yet created — connector will create it on first run; re-run this script after connector starts)"
done

log ""
log "Done. Storage safeguards:"
log "  RDS WAL          max_slot_wal_keep_size = 50 GB"
log "  Kafka (4 topics) retention.bytes = 350 GB each = 1400 GB max"
log "  Postgres data    72-hour rolling trim at ~11 GB/day = ~33 GB"
log "  Total                                 < 1483 GB  (under 1.5 TB)"
log ""
log "Monitor connector status:"
log "  confluent connect cluster list"
log "  confluent connect cluster describe <connector-id>"
