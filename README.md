# kube-shadow-etl-guardian

A creative ETL reliability project: run a **primary** and **shadow** transform in parallel, compare them with a drift gate, and only promote to gold if divergence is within strict thresholds.

## Idea
This project treats ETL release safety like software canarying:
- Primary pipeline = current trusted logic.
- Shadow pipeline = candidate logic running on the same input.
- Drift gate = automated promotion control.

If shadow diverges too far from primary on key metrics, promotion is blocked and audit evidence is emitted.

## Why this is different
Most ETL demos stop at orchestration. This one demonstrates:
- Controlled rollout of transformation logic.
- Measured drift policies before publication.
- Deterministic failcase for reliability interviews.

## Stack
- Kubernetes (Docker Desktop target)
- Airflow (DAG orchestration)
- MinIO (bronze/silver/gold/audit)
- Optional Spark Operator manifests for K8s transforms
- Python ETL core + drift-gate checks
- Postgres curated serving table

## DAG: `shadow_guardian_etl`
1. `t01_generate_events`
2. `t02_ingest_bronze`
3. `t03_transform_primary`
4. `t04_transform_shadow`
5. `t05_compare_and_gate`
6. `t06_publish_gold`
7. `t07_emit_audit_bundle`

## 5-minute demo
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`
6. `make failcase` (shows drift gate block)

## Operator commands
- `make bootstrap`
- `make deploy`
- `make seed`
- `make trigger`
- `make verify`
- `make failcase`
- `make teardown`

## Drift checks
`src/quality/drift_rules.yaml`
- `row_count_diff_pct`
- `avg_torque_diff_pct`
- `jitter_p95_diff_pct`

## Validation artifacts
- `docs/validation/DQ.md`
- `docs/validation/IQ.md`
- `docs/validation/OQ.md`
- `docs/validation/PQ.md`
- `docs/validation/traceability-matrix.md`
