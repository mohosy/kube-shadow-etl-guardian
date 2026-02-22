from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml

from etl.contracts import DriftCheckResult


class DriftGateError(RuntimeError):
    pass


@dataclass(frozen=True)
class DriftRule:
    id: str
    threshold: float
    hard_fail: bool


def _rules(path: Path) -> list[DriftRule]:
    with path.open("r", encoding="utf-8") as f:
        payload = yaml.safe_load(f) or {}

    checks = payload.get("checks", [])
    if not isinstance(checks, list):
        raise ValueError("drift rules format invalid")

    parsed: list[DriftRule] = []
    for item in checks:
        if not isinstance(item, dict):
            raise ValueError("rule entry must be object")
        parsed.append(
            DriftRule(
                id=str(item["id"]),
                threshold=float(str(item["threshold"])),
                hard_fail=bool(item.get("hard_fail", False)),
            )
        )
    return parsed


def _safe_pct_delta(a: float, b: float) -> float:
    denom = max(abs(a), 1e-9)
    return abs(a - b) / denom


def evaluate_drift(
    primary: pd.DataFrame,
    shadow: pd.DataFrame,
    run_id: str,
    rules_path: Path,
) -> tuple[list[DriftCheckResult], bool]:
    checks = _rules(rules_path)
    ts = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    row_diff = _safe_pct_delta(float(len(primary)), float(len(shadow)))

    merged = primary.merge(
        shadow,
        on="phase",
        how="outer",
        suffixes=("_primary", "_shadow"),
    )
    merged = merged.fillna(0)

    torque_deltas = merged.apply(
        lambda row: _safe_pct_delta(
            float(row["avg_torque_nm_primary"]), float(row["avg_torque_nm_shadow"])
        ),
        axis=1,
    )
    jitter_deltas = merged.apply(
        lambda row: _safe_pct_delta(
            float(row["jitter_p95_mm_primary"]), float(row["jitter_p95_mm_shadow"])
        ),
        axis=1,
    )

    observed_by_id: dict[str, float] = {
        "row_count_diff_pct": float(row_diff),
        "avg_torque_diff_pct": float(torque_deltas.mean() if len(torque_deltas) else 0.0),
        "jitter_p95_diff_pct": float(jitter_deltas.mean() if len(jitter_deltas) else 0.0),
    }

    results: list[DriftCheckResult] = []
    hard_failures: list[str] = []

    for rule in checks:
        observed = observed_by_id.get(rule.id)
        if observed is None:
            raise ValueError(f"Unsupported drift rule id: {rule.id}")
        passed = observed <= rule.threshold
        if rule.hard_fail and not passed:
            hard_failures.append(rule.id)

        results.append(
            DriftCheckResult(
                run_id=run_id,
                check_id=rule.id,
                status="PASS" if passed else "FAIL",
                observed_value=round(observed, 8),
                threshold=rule.threshold,
                checked_at_utc=ts,
            )
        )

    return results, not hard_failures
