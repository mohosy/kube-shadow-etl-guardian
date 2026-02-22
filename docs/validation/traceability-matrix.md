# Traceability Matrix

| Requirement | Implementation | Evidence |
|---|---|---|
| Shadow promotion gating | `src/quality/gate.py` + `src/etl/pipeline.py::stage_compare_and_gate` | `tests/unit/test_gate.py` |
| Contract-safe ingest | `src/etl/contracts.py` + `stage_ingest` | `tests/unit/test_generator.py` |
| Dual transform outputs | `stage_transform_primary` / `stage_transform_shadow` | `tests/unit/test_transform.py` |
| Replay-safe serving writes | `src/etl/publish.py` | `tests/integration/test_postgres_upsert.py` |
