#!/usr/bin/env bash
set -euo pipefail

RUN_ID="manual-$(date -u +%Y%m%dT%H%M%SZ)"
CONF='{"inject_drift": false, "shadow_bias": 1.0}'

kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger shadow_guardian_etl --run-id "$RUN_ID" --conf "$CONF"

echo "Triggered run: $RUN_ID"
