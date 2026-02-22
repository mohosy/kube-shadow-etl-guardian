from __future__ import annotations

from collections.abc import Iterable

import pandas as pd
import psycopg

TABLE_NAME = "phase_batch_summary"


def ensure_table(conn: psycopg.Connection[tuple]) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                batch_id TEXT NOT NULL,
                phase TEXT NOT NULL,
                session_count INTEGER NOT NULL,
                avg_torque_nm DOUBLE PRECISION NOT NULL,
                jitter_p95_mm DOUBLE PRECISION NOT NULL,
                anomaly_events INTEGER NOT NULL,
                unstable_packets INTEGER NOT NULL,
                quality_status TEXT NOT NULL,
                loaded_at_utc TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (batch_id, phase)
            )
            """
        )


def upsert(frame: pd.DataFrame, dsn: str, quality_status: str) -> int:
    if frame.empty or not dsn:
        return 0

    staged = frame.copy()
    staged["quality_status"] = quality_status

    rows: Iterable[tuple] = staged[
        [
            "batch_id",
            "phase",
            "session_count",
            "avg_torque_nm",
            "jitter_p95_mm",
            "anomaly_events",
            "unstable_packets",
            "quality_status",
            "loaded_at_utc",
        ]
    ].itertuples(index=False, name=None)

    with psycopg.connect(dsn) as conn:
        ensure_table(conn)
        with conn.cursor() as cur:
            cur.executemany(
                f"""
                INSERT INTO {TABLE_NAME} (
                    batch_id, phase, session_count, avg_torque_nm, jitter_p95_mm,
                    anomaly_events, unstable_packets, quality_status, loaded_at_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id, phase)
                DO UPDATE SET
                    session_count = EXCLUDED.session_count,
                    avg_torque_nm = EXCLUDED.avg_torque_nm,
                    jitter_p95_mm = EXCLUDED.jitter_p95_mm,
                    anomaly_events = EXCLUDED.anomaly_events,
                    unstable_packets = EXCLUDED.unstable_packets,
                    quality_status = EXCLUDED.quality_status,
                    loaded_at_utc = EXCLUDED.loaded_at_utc
                """,
                list(rows),
            )
        conn.commit()

    return len(staged)
