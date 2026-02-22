# Runbook: kube-shadow-etl-guardian

## Goal
Run a shadow ETL release pattern locally on Kubernetes and verify drift-gated promotion.

## Normal run
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`

## Drift failcase
1. `make failcase`
2. Verify latest DAG run fails at `t05_compare_and_gate`.
3. Inspect drift checks in audit bucket path for the run id.

## Local no-Kubernetes dry run
1. Keep `config/settings.yaml` with `storage_backend: local`.
2. `python3 -m pip install -r requirements-dev.txt`
3. `PYTHONPATH=src python3 -m etl.pipeline run-all --run-id local-shadow-001 --inject-drift --shadow-bias 1.3`

## Teardown
- `make teardown`
