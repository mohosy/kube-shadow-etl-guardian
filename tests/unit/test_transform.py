import pandas as pd

from etl.transform import summarize_events


def test_transform_summary_columns_and_bias_effect() -> None:
    frame = pd.DataFrame(
        [
            {
                "session_id": "s1",
                "phase": "CUT",
                "torque_nm": 100.0,
                "motion_jitter_mm": 1.0,
                "anomaly_flag": False,
                "packet_loss_pct": 1.2,
            },
            {
                "session_id": "s2",
                "phase": "CUT",
                "torque_nm": 80.0,
                "motion_jitter_mm": 0.8,
                "anomaly_flag": True,
                "packet_loss_pct": 1.8,
            },
        ]
    )

    base = summarize_events(frame, batch_id="b1", variant="primary", torque_multiplier=1.0)
    biased = summarize_events(frame, batch_id="b1", variant="shadow", torque_multiplier=1.2)

    assert "avg_torque_nm" in base.columns
    assert float(biased["avg_torque_nm"].iloc[0]) > float(base["avg_torque_nm"].iloc[0])
