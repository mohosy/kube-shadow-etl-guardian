import os

import pandas as pd
import psycopg
import pytest

from etl.publish import TABLE_NAME, upsert


@pytest.mark.integration
def test_postgres_upsert_idempotent() -> None:
    dsn = os.getenv("INTEG_POSTGRES_DSN")
    if not dsn:
        pytest.skip("INTEG_POSTGRES_DSN not set")

    frame = pd.DataFrame(
        [
            {
                "batch_id": "batch-x",
                "phase": "CUT",
                "session_count": 2,
                "avg_torque_nm": 91.1,
                "jitter_p95_mm": 1.02,
                "anomaly_events": 1,
                "unstable_packets": 0,
                "loaded_at_utc": "2026-01-01T00:00:00Z",
            }
        ]
    )

    upsert(frame, dsn, quality_status="PASS")
    upsert(frame, dsn, quality_status="PASS")

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) FROM {TABLE_NAME} WHERE batch_id=%s AND phase=%s",
                ("batch-x", "CUT"),
            )
            count = cur.fetchone()[0]

    assert count == 1
