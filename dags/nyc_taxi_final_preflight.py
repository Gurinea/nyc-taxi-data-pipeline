"""Validate Airflow secrets and source data without creating cloud compute."""

from __future__ import annotations

import json
from datetime import datetime, timedelta

from airflow.hooks.base import BaseHook
from airflow.models import DAG, Variable

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator


EXPECTED_SOURCE = "Academic Torrents 4f465810b86c6b793d1c7556fe3936441081992e"
EXPECTED_TORRENT_SHA256 = "633ebf1ed51749fd7ca02204701cbbca12b1e30807c4b66f4b7ae6e9380948c3"
EXPECTED_PARQUET_FILE_COUNT = 800
MIN_SOURCE_BYTES = 30 * 1024**3
MAX_SOURCE_BYTES = 50 * 1024**3


def validate_lockbox_and_manifest() -> None:
    import boto3

    runtime = Variable.get("de_final_runtime", deserialize_json=True)
    if not isinstance(runtime, dict):
        raise ValueError("de_final_runtime must be a JSON object")
    required = {
        "folder_id",
        "subnet_id",
        "dataproc_sa_id",
        "security_group_id",
        "work_bucket",
        "raw_bucket",
        "ssh_public_key",
        "clickhouse_host",
        "clickhouse_secret_id",
        "compute_preset",
    }
    missing = sorted(name for name in required if not runtime.get(name))
    if missing:
        raise ValueError("Missing runtime values: " + ", ".join(missing))
    if runtime["compute_preset"] not in {"s2.medium", "s2.small"}:
        raise ValueError("compute_preset must be s2.medium or s2.small")

    BaseHook.get_connection("yandexcloud_default")
    connection = BaseHook.get_connection("de_final_s3")
    extra = connection.extra_dejson
    client = boto3.client(
        "s3",
        endpoint_url=extra.get("endpoint_url", "https://storage.yandexcloud.net"),
        aws_access_key_id=connection.login,
        aws_secret_access_key=connection.password,
        region_name=extra.get("region_name", "ru-central1"),
    )
    payload = client.get_object(
        Bucket=runtime["raw_bucket"],
        Key="raw/manifest.json",
    )["Body"].read()
    manifest = json.loads(payload.decode("utf-8"))
    errors = []
    if int(manifest.get("parquet_file_count", 0)) != EXPECTED_PARQUET_FILE_COUNT:
        errors.append("Parquet file count is incorrect")
    total_bytes = int(manifest.get("total_bytes", 0))
    if not MIN_SOURCE_BYTES <= total_bytes <= MAX_SOURCE_BYTES:
        errors.append("source size is outside the expected range")
    if manifest.get("source") != EXPECTED_SOURCE:
        errors.append("source identity is incorrect")
    if manifest.get("torrent_sha256") != EXPECTED_TORRENT_SHA256:
        errors.append("torrent SHA-256 is incorrect")
    if errors:
        raise ValueError("Preflight failed: " + "; ".join(errors))

    print(
        "Preflight passed: runtime variable, two connections, "
        f"{EXPECTED_PARQUET_FILE_COUNT} source files and manifest are valid"
    )


with DAG(
    dag_id="nyc_taxi_final_preflight",
    description="Safe preflight for the NYC Taxi final project",
    start_date=datetime(2026, 8, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "evgenii_gurin",
        "retries": 0,
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["skillbox", "nyc-taxi", "preflight"],
) as dag:
    PythonOperator(
        task_id="validate_lockbox_and_manifest",
        python_callable=validate_lockbox_and_manifest,
    )
