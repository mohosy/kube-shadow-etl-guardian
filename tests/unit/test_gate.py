from pathlib import Path

import pandas as pd

from quality.gate import evaluate_drift

RULES = Path(__file__).resolve().parents[2] / "src" / "quality" / "drift_rules.yaml"


def _frame(mult: float) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "phase": "CUT",
                "avg_torque_nm": 100.0 * mult,
                "jitter_p95_mm": 1.0 * mult,
            },
            {
                "phase": "SUTURE",
                "avg_torque_nm": 70.0 * mult,
                "jitter_p95_mm": 0.7 * mult,
            },
        ]
    )


def test_gate_passes_small_delta() -> None:
    results, passed = evaluate_drift(_frame(1.0), _frame(1.01), run_id="r1", rules_path=RULES)
    assert passed is True
    assert all(row.status == "PASS" for row in results)


def test_gate_blocks_large_delta() -> None:
    results, passed = evaluate_drift(_frame(1.0), _frame(1.3), run_id="r2", rules_path=RULES)
    assert passed is False
    assert any(row.status == "FAIL" for row in results)
