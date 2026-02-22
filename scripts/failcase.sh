#!/usr/bin/env bash
set -euo pipefail

RUN_ID="drift-$(date -u +%Y%m%dT%H%M%SZ)"
CONF='{"inject_drift": true, "shadow_bias": 1.35}'

kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger shadow_guardian_etl --run-id "$RUN_ID" --conf "$CONF"

echo "Triggered drift failcase: $RUN_ID"
