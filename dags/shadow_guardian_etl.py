from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

try:
    from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
except Exception:  # pragma: no cover
    SparkKubernetesOperator = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from etl.pipeline import (  # noqa: E402
    stage_compare_and_gate,
    stage_emit_audit_bundle,
    stage_generate,
    stage_ingest,
    stage_publish_gold,
    stage_transform_primary,
    stage_transform_shadow,
    today_utc,
)
from etl.settings import load_settings  # noqa: E402


def _run_id(context: dict[str, Any]) -> str:
    dag_run = context.get("dag_run")
    if dag_run is None:
        return datetime.now(timezone.utc).strftime("manual-%Y%m%dT%H%M%SZ")
    return dag_run.run_id.replace(":", "_")


def _ds(context: dict[str, Any]) -> str:
    return str(context.get("ds") or today_utc())


def _inject_drift(context: dict[str, Any]) -> bool:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        return bool(dag_run.conf.get("inject_drift", False))
    return False


def _shadow_bias(context: dict[str, Any]) -> float:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        return float(dag_run.conf.get("shadow_bias", 1.0))
    return 1.0


def t01_generate_events(**context: dict[str, Any]) -> None:
    stage_generate(
        run_id=_run_id(context),
        count=500,
        seed=11,
        settings=load_settings(),
        ds=_ds(context),
    )


def t02_ingest_bronze(**context: dict[str, Any]) -> None:
    stage_ingest(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t03_transform_primary(**context: dict[str, Any]) -> None:
    stage_transform_primary(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t04_transform_shadow(**context: dict[str, Any]) -> None:
    stage_transform_shadow(
        run_id=_run_id(context),
        settings=load_settings(),
        ds=_ds(context),
        inject_drift=_inject_drift(context),
        shadow_bias=_shadow_bias(context),
    )


def t05_compare_and_gate(**context: dict[str, Any]) -> None:
    stage_compare_and_gate(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t06_publish_gold(**context: dict[str, Any]) -> None:
    stage_publish_gold(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t07_emit_audit_bundle(**context: dict[str, Any]) -> None:
    stage_emit_audit_bundle(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

use_spark_k8s = str(os.getenv("USE_SPARK_K8S", "false")).lower() in {"1", "true", "yes"}

with DAG(
    dag_id="shadow_guardian_etl",
    description="Dual-run ETL with shadow drift gate",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["kubernetes", "etl", "shadow", "drift-gate"],
) as dag:
    generate = PythonOperator(task_id="t01_generate_events", python_callable=t01_generate_events)
    ingest = PythonOperator(task_id="t02_ingest_bronze", python_callable=t02_ingest_bronze)

    if SparkKubernetesOperator is not None and use_spark_k8s:
        primary = SparkKubernetesOperator(
            task_id="t03_transform_primary",
            namespace=os.getenv("SPARK_NAMESPACE", "spark"),
            application_file="/opt/airflow/dags/repo/k8s/spark/primary_transform.yaml",
            do_xcom_push=False,
        )
        shadow = SparkKubernetesOperator(
            task_id="t04_transform_shadow",
            namespace=os.getenv("SPARK_NAMESPACE", "spark"),
            application_file="/opt/airflow/dags/repo/k8s/spark/shadow_transform.yaml",
            do_xcom_push=False,
        )
    else:
        primary = PythonOperator(
            task_id="t03_transform_primary", python_callable=t03_transform_primary
        )
        shadow = PythonOperator(
            task_id="t04_transform_shadow", python_callable=t04_transform_shadow
        )

    compare = PythonOperator(task_id="t05_compare_and_gate", python_callable=t05_compare_and_gate)
    publish = PythonOperator(task_id="t06_publish_gold", python_callable=t06_publish_gold)
    audit = PythonOperator(task_id="t07_emit_audit_bundle", python_callable=t07_emit_audit_bundle)

    generate >> ingest >> primary >> shadow >> compare >> publish >> audit
