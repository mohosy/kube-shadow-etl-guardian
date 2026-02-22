# IQ (Installation Qualification)

## Objective
Validate installation of required platform components.

## Steps
- `make bootstrap`
- `make deploy`

## Evidence
- Namespaces present: airflow, minio, spark, postgres.
- Helm releases present.
- Airflow secret `pipeline-secrets` exists.
