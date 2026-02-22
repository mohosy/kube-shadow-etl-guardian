from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd


def summarize_events(
    frame: pd.DataFrame, batch_id: str, variant: str, torque_multiplier: float = 1.0
) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(
            columns=[
                "batch_id",
                "variant",
                "phase",
                "session_count",
                "avg_torque_nm",
                "jitter_p95_mm",
                "anomaly_events",
                "unstable_packets",
                "loaded_at_utc",
            ]
        )

    adjusted = frame.copy()
    adjusted["torque_nm"] = adjusted["torque_nm"] * torque_multiplier
    adjusted["motion_jitter_mm"] = adjusted["motion_jitter_mm"] * torque_multiplier

    grouped = (
        adjusted.groupby("phase", as_index=False)
        .agg(
            session_count=("session_id", "nunique"),
            avg_torque_nm=("torque_nm", "mean"),
            jitter_p95_mm=("motion_jitter_mm", lambda col: float(col.quantile(0.95))),
            anomaly_events=("anomaly_flag", lambda col: int(col.sum())),
            unstable_packets=("packet_loss_pct", lambda col: int((col > 1.5).sum())),
        )
        .sort_values("phase")
    )

    grouped["batch_id"] = batch_id
    grouped["variant"] = variant
    grouped["loaded_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    grouped["avg_torque_nm"] = grouped["avg_torque_nm"].round(6)
    grouped["jitter_p95_mm"] = grouped["jitter_p95_mm"].round(6)

    return grouped[
        [
            "batch_id",
            "variant",
            "phase",
            "session_count",
            "avg_torque_nm",
            "jitter_p95_mm",
            "anomaly_events",
            "unstable_packets",
            "loaded_at_utc",
        ]
    ]
