#!/usr/bin/env bash
# stop.sh — Gracefully stop ShadowTraffic for maintenance.
# CDC connector, Flink jobs, and Kafka configs are unaffected.
# Resume with: bash start.sh

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

echo "Stopping ShadowTraffic and trimmer..."
docker compose stop shadowtraffic trimmer

echo ""
docker compose ps
echo ""
echo "ShadowTraffic stopped. RDS data and CDC connector are intact."
echo "Resume with: bash start.sh"
