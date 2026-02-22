#!/usr/bin/env bash
set -euo pipefail

echo "=== Namespaces ==="
kubectl get ns airflow minio spark postgres

echo "=== Airflow DAG runs ==="
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags list-runs -d shadow_guardian_etl | tail -n 10

echo "=== Postgres sample ==="
kubectl -n postgres exec deploy/etl-postgres -- \
  psql -U etl_user -d etl -c "SELECT batch_id, phase, quality_status, loaded_at_utc FROM phase_batch_summary ORDER BY loaded_at_utc DESC LIMIT 10;"
