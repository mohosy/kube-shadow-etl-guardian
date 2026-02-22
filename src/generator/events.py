from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from etl.contracts import PHASES, SurgicalEventRecord


def generate_events(run_id: str, count: int, seed: int) -> list[SurgicalEventRecord]:
    rng = random.Random(seed)
    phases = sorted(PHASES)
    now = datetime.now(timezone.utc)

    rows: list[SurgicalEventRecord] = []
    for idx in range(count):
        ts = now + timedelta(milliseconds=200 * idx)
        rows.append(
            SurgicalEventRecord(
                event_id=str(uuid4()),
                session_id=f"session-{run_id}-{idx // 20:03d}",
                ts_utc=ts.isoformat().replace("+00:00", "Z"),
                robot_id=f"dv5-{rng.randint(1, 10):03d}",
                phase=phases[rng.randint(0, len(phases) - 1)],
                torque_nm=round(rng.uniform(15.0, 130.0), 4),
                motion_jitter_mm=round(rng.uniform(0.01, 1.75), 4),
                packet_loss_pct=round(rng.uniform(0.0, 2.8), 4),
                anomaly_flag=rng.random() < 0.07,
                firmware_version=f"5.{rng.randint(0, 8)}.{rng.randint(0, 15)}",
            )
        )

    return rows
