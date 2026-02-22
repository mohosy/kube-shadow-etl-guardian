from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from etl.contracts import SurgicalEventRecord
from etl.publish import upsert
from etl.settings import Settings, load_settings
from etl.storage import build_store
from etl.transform import summarize_events
from generator.events import generate_events
from quality.gate import DriftGateError, evaluate_drift


def today_utc() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _rules_path() -> Path:
    return Path(__file__).resolve().parents[1] / "quality" / "drift_rules.yaml"


def _staging_key(run_id: str, ds: str) -> str:
    return f"staging/date={ds}/run_id={run_id}/events.jsonl"


def _bronze_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/events.jsonl"


def _primary_silver_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/variant=primary/summary.parquet"


def _shadow_silver_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/variant=shadow/summary.parquet"


def _gold_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/phase_batch_summary.parquet"


def _drift_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/drift_checks.json"


def _audit_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/audit_bundle.json"


def stage_generate(
    run_id: str, count: int, seed: int, settings: Settings, ds: str
) -> dict[str, object]:
    store = build_store(settings)
    events = generate_events(run_id=run_id, count=count, seed=seed)
    payload = [record.as_dict() for record in events]
    store.put_jsonl(settings.bronze_bucket, _staging_key(run_id, ds), payload)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(payload),
        "staging_key": _staging_key(run_id, ds),
    }


def stage_ingest(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    staged = store.get_jsonl(settings.bronze_bucket, _staging_key(run_id, ds))
    canonical = [SurgicalEventRecord.from_dict(row).as_dict() for row in staged]
    store.put_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds), canonical)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(canonical),
        "bronze_key": _bronze_key(run_id, ds),
    }


def _bronze_df(run_id: str, settings: Settings, ds: str) -> pd.DataFrame:
    store = build_store(settings)
    rows = store.get_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds))
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise RuntimeError("No bronze events found")
    return frame


def stage_transform_primary(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    summary = summarize_events(
        frame=_bronze_df(run_id, settings, ds),
        batch_id=run_id,
        variant="primary",
        torque_multiplier=1.0,
    )
    store.put_parquet_df(settings.silver_bucket, _primary_silver_key(run_id, ds), summary)
    return {
        "run_id": run_id,
        "date": ds,
        "silver_key": _primary_silver_key(run_id, ds),
        "rows": len(summary),
    }


def stage_transform_shadow(
    run_id: str,
    settings: Settings,
    ds: str,
    inject_drift: bool,
    shadow_bias: float,
) -> dict[str, object]:
    store = build_store(settings)
    effective_bias = shadow_bias if inject_drift else 1.0
    summary = summarize_events(
        frame=_bronze_df(run_id, settings, ds),
        batch_id=run_id,
        variant="shadow",
        torque_multiplier=effective_bias,
    )
    store.put_parquet_df(settings.silver_bucket, _shadow_silver_key(run_id, ds), summary)
    return {
        "run_id": run_id,
        "date": ds,
        "silver_key": _shadow_silver_key(run_id, ds),
        "rows": len(summary),
        "effective_bias": effective_bias,
    }


def stage_compare_and_gate(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    primary = store.get_parquet_df(settings.silver_bucket, _primary_silver_key(run_id, ds))
    shadow = store.get_parquet_df(settings.silver_bucket, _shadow_silver_key(run_id, ds))

    results, passed = evaluate_drift(
        primary=primary,
        shadow=shadow,
        run_id=run_id,
        rules_path=_rules_path(),
    )
    payload = [asdict(row) for row in results]
    store.put_json(
        settings.audit_bucket, _drift_key(run_id, ds), {"checks": payload, "passed": passed}
    )

    if not passed:
        raise DriftGateError(f"Shadow drift gate blocked promotion for run_id={run_id}")

    return {"run_id": run_id, "date": ds, "checks": len(payload), "passed": passed}


def stage_publish_gold(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    primary = store.get_parquet_df(settings.silver_bucket, _primary_silver_key(run_id, ds))
    gate = store.get_json(settings.audit_bucket, _drift_key(run_id, ds))
    quality_status = "PASS" if bool(gate.get("passed")) else "FAIL"

    store.put_parquet_df(settings.gold_bucket, _gold_key(run_id, ds), primary)
    upserted = upsert(primary, settings.postgres_dsn, quality_status=quality_status)

    return {
        "run_id": run_id,
        "date": ds,
        "gold_key": _gold_key(run_id, ds),
        "quality_status": quality_status,
        "upserted_rows": upserted,
    }


def stage_emit_audit_bundle(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    bundle: dict[str, object] = {
        "run_id": run_id,
        "date": ds,
        "generated_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "artifacts": {
            "bronze": _bronze_key(run_id, ds),
            "silver_primary": _primary_silver_key(run_id, ds),
            "silver_shadow": _shadow_silver_key(run_id, ds),
            "drift_checks": _drift_key(run_id, ds),
            "gold": _gold_key(run_id, ds),
        },
    }
    store.put_json(settings.audit_bucket, _audit_key(run_id, ds), bundle)
    return bundle


def run_all(
    run_id: str,
    settings: Settings,
    ds: str,
    count: int,
    seed: int,
    inject_drift: bool,
    shadow_bias: float,
) -> None:
    stage_generate(run_id, count, seed, settings, ds)
    stage_ingest(run_id, settings, ds)
    stage_transform_primary(run_id, settings, ds)
    stage_transform_shadow(run_id, settings, ds, inject_drift=inject_drift, shadow_bias=shadow_bias)
    stage_compare_and_gate(run_id, settings, ds)
    stage_publish_gold(run_id, settings, ds)
    stage_emit_audit_bundle(run_id, settings, ds)


def main() -> int:
    parser = argparse.ArgumentParser(description="Shadow ETL pipeline runner")
    parser.add_argument(
        "command",
        choices=[
            "run-all",
            "generate",
            "ingest",
            "transform-primary",
            "transform-shadow",
            "compare",
            "publish",
            "audit",
        ],
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--date", default=today_utc())
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--inject-drift", action="store_true")
    parser.add_argument("--shadow-bias", type=float, default=1.0)
    args = parser.parse_args()

    settings = load_settings()

    try:
        if args.command == "run-all":
            run_all(
                run_id=args.run_id,
                settings=settings,
                ds=args.date,
                count=args.count,
                seed=args.seed,
                inject_drift=args.inject_drift,
                shadow_bias=args.shadow_bias,
            )
            print(json.dumps({"status": "ok", "run_id": args.run_id}))
        elif args.command == "generate":
            print(
                json.dumps(stage_generate(args.run_id, args.count, args.seed, settings, args.date))
            )
        elif args.command == "ingest":
            print(json.dumps(stage_ingest(args.run_id, settings, args.date)))
        elif args.command == "transform-primary":
            print(json.dumps(stage_transform_primary(args.run_id, settings, args.date)))
        elif args.command == "transform-shadow":
            print(
                json.dumps(
                    stage_transform_shadow(
                        args.run_id,
                        settings,
                        args.date,
                        inject_drift=args.inject_drift,
                        shadow_bias=args.shadow_bias,
                    )
                )
            )
        elif args.command == "compare":
            print(json.dumps(stage_compare_and_gate(args.run_id, settings, args.date)))
        elif args.command == "publish":
            print(json.dumps(stage_publish_gold(args.run_id, settings, args.date)))
        elif args.command == "audit":
            print(json.dumps(stage_emit_audit_bundle(args.run_id, settings, args.date)))
    except DriftGateError as exc:
        print(json.dumps({"status": "blocked", "run_id": args.run_id, "reason": str(exc)}))
        return 2

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
