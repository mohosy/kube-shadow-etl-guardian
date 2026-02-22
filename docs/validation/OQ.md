# OQ (Operational Qualification)

## Objective
Verify behavior for both normal and drift-failure operations.

## Normal path
- Trigger DAG with `inject_drift=false`.
- Confirm publish stage executes.

## Fail path
- Trigger DAG with `inject_drift=true` and `shadow_bias=1.35`.
- Confirm compare gate blocks publish.
