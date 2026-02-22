# DQ (Design Qualification)

## Objective
Qualify the design for safe ETL promotion by requiring shadow-to-primary drift checks before publishing curated outputs.

## Controls
- Contract validation at ingestion.
- Parallel primary/shadow transform strategy.
- Hard-fail drift gate checks.
- Audit bundle for every run.
