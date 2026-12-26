"""Orchestrate one sample or full NYC Taxi run on temporary Data Processing."""

from __future__ import annotations

import json
from datetime import datetime, timedelta

from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.models import DAG, Variable
from airflow.models.param import Param
from airflow.providers.yandex.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocCreatePysparkJobOperator,
    DataprocDeleteClusterOperator,
)
from airflow.utils.trigger_rule import TriggerRule

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator


class TemplatedPysparkOperator(DataprocCreatePysparkJobOperator):
    """Provider 4.5 did not template all fields used by this DAG."""

    template_fields = tuple(
        dict.fromkeys(
            (
                *DataprocCreatePysparkJobOperator.template_fields,
                "main_python_file_uri",
                "python_file_uris",
                "args",
                "name",
            )
        )
    )


class TemplatedCreateClusterOperator(DataprocCreateClusterOperator):
    """Render the cluster name before sending it to Yandex Cloud."""

    template_fields = tuple(
        dict.fromkeys(
            (
                *DataprocCreateClusterOperator.template_fields,
                "cluster_name",
            )
        )
    )


class SafeDeleteClusterOperator(DataprocDeleteClusterOperator):
    def execute(self, context):
        cluster_exists = bool(self.cluster_id) and str(self.cluster_id).lower() not in {
            "none",
            "null",
        }
        if cluster_exists:
            super().execute(context)
            self.log.info("Temporary Data Processing cluster deleted")
        else:
            self.log.info("No Data Processing cluster ID is available for cleanup")

        non_success = sorted(
            task_instance.task_id
            for task_instance in context["dag_run"].get_task_instances()
            if task_instance.task_id != self.task_id and task_instance.state != "success"
        )
        if non_success:
            raise AirflowException(
                "Pipeline tasks did not succeed; cleanup has finished: "
                + ", ".join(non_success)
            )
        if not cluster_exists:
            raise AirflowException("Data Processing cluster ID is missing after successful tasks")


RUNTIME = Variable.get("de_final_runtime", default_var="{}", deserialize_json=True)
if not isinstance(RUNTIME, dict):
    RUNTIME = {}


def runtime_value(name: str) -> str:
    return str(RUNTIME.get(name, f"SET_AIRFLOW_VARIABLE_{name}"))


FOLDER_ID = runtime_value("folder_id")
SUBNET_ID = runtime_value("subnet_id")
DATAPROC_SA_ID = runtime_value("dataproc_sa_id")
SECURITY_GROUP_ID = runtime_value("security_group_id")
WORK_BUCKET = runtime_value("work_bucket")
RAW_BUCKET = runtime_value("raw_bucket")
SSH_PUBLIC_KEY = runtime_value("ssh_public_key")
CLICKHOUSE_HOST = runtime_value("clickhouse_host")
CLICKHOUSE_SECRET_ID = runtime_value("clickhouse_secret_id")
COMPUTE_PRESET = runtime_value("compute_preset")
COMPUTE_NODE_COUNT = 3 if COMPUTE_PRESET == "s2.medium" else 2
CONNECTION_ID = "yandexcloud_default"
S3_CONNECTION_ID = "de_final_s3"
EXPECTED_SOURCE = "Academic Torrents 4f465810b86c6b793d1c7556fe3936441081992e"
EXPECTED_TORRENT_SHA256 = "633ebf1ed51749fd7ca02204701cbbca12b1e30807c4b66f4b7ae6e9380948c3"
EXPECTED_PARQUET_FILE_COUNT = 800
MIN_SOURCE_BYTES = 30 * 1024**3
MAX_SOURCE_BYTES = 50 * 1024**3

CODE_ROOT = f"s3a://{WORK_BUCKET}/code"
CONFIG_URI = f"{CODE_ROOT}/config/project.yaml"
PACKAGE_URI = f"{CODE_ROOT}/nyc_taxi.zip"
CLUSTER_ID = "{{ ti.xcom_pull(task_ids='create_cluster', key='cluster_id') }}"
RUN_ID = "{{ dag_run.logical_date.strftime('%Y%m%d-%H%M%S') }}"
RUN_MODE = "{{ dag_run.conf.get('run_mode', params.run_mode) if dag_run else params.run_mode }}"


def validate_runtime_values(**context) -> None:
    required = {
        "folder_id": FOLDER_ID,
        "subnet_id": SUBNET_ID,
        "dataproc_sa_id": DATAPROC_SA_ID,
        "security_group_id": SECURITY_GROUP_ID,
        "work_bucket": WORK_BUCKET,
        "raw_bucket": RAW_BUCKET,
        "ssh_public_key": SSH_PUBLIC_KEY,
        "clickhouse_host": CLICKHOUSE_HOST,
        "clickhouse_secret_id": CLICKHOUSE_SECRET_ID,
    }
    unresolved = [name for name, value in required.items() if not value or value.startswith("SET_")]
    if unresolved:
        raise ValueError("Unconfigured Airflow values: " + ", ".join(sorted(unresolved)))
    if COMPUTE_PRESET not in {"s2.medium", "s2.small"}:
        raise ValueError("compute_preset must be s2.medium or s2.small")
    BaseHook.get_connection(CONNECTION_ID)
    BaseHook.get_connection(S3_CONNECTION_ID)
    dag_run = context.get("dag_run")
    run_conf = dag_run.conf if dag_run else {}
    run_mode = (run_conf or {}).get("run_mode", context["params"]["run_mode"])
    if run_mode not in {"sample", "full"}:
        raise ValueError("run_mode must be sample or full")


def check_source_manifest(**context) -> None:
    import boto3

    connection = BaseHook.get_connection(S3_CONNECTION_ID)
    extra = connection.extra_dejson
    client = boto3.client(
        "s3",
        endpoint_url=extra.get("endpoint_url", "https://storage.yandexcloud.net"),
        aws_access_key_id=connection.login,
        aws_secret_access_key=connection.password,
        region_name=extra.get("region_name", "ru-central1"),
    )
    payload = client.get_object(Bucket=RAW_BUCKET, Key="raw/manifest.json")["Body"].read()
    manifest = json.loads(payload.decode("utf-8"))
    file_count = int(manifest.get("parquet_file_count", 0))
    total_bytes = int(manifest.get("total_bytes", 0))
    errors: list[str] = []
    if file_count != EXPECTED_PARQUET_FILE_COUNT:
        errors.append(
            f"expected {EXPECTED_PARQUET_FILE_COUNT} Parquet files, got {file_count}"
        )
    if not MIN_SOURCE_BYTES <= total_bytes <= MAX_SOURCE_BYTES:
        errors.append(f"unexpected total_bytes: {total_bytes}")
    if manifest.get("source") != EXPECTED_SOURCE:
        errors.append("source identity is incorrect")
    if manifest.get("torrent_sha256") != EXPECTED_TORRENT_SHA256:
        errors.append("torrent_sha256 is incorrect")
    if not manifest.get("created_at"):
        errors.append("created_at is missing")
    if errors:
        raise ValueError("Source manifest validation failed: " + "; ".join(errors))


COMMON_ARGS = ["--config-uri", CONFIG_URI, "--run-id", RUN_ID, "--run-mode", RUN_MODE]
CLICKHOUSE_ARGS = [
    *COMMON_ARGS,
    "--clickhouse-host",
    CLICKHOUSE_HOST,
    "--clickhouse-secret-id",
    CLICKHOUSE_SECRET_ID,
]
JOB_PROPERTIES = {
    "spark.submit.deployMode": "client",
    "spark.dynamicAllocation.enabled": "false",
    "spark.executor.instances": str(COMPUTE_NODE_COUNT),
    "spark.executor.cores": "7" if COMPUTE_PRESET == "s2.medium" else "3",
    "spark.executor.memory": "20g" if COMPUTE_PRESET == "s2.medium" else "10g",
    "spark.executor.memoryOverhead": "2g" if COMPUTE_PRESET == "s2.medium" else "1g",
    "spark.driver.cores": "2",
    "spark.driver.memory": "8g",
    "spark.sql.adaptive.enabled": "true",
}


with DAG(
    dag_id="nyc_taxi_final_pipeline",
    description="NYC Taxi 2009-2016 final Data Engineer pipeline",
    start_date=datetime(2026, 8, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"run_mode": Param("sample", enum=["sample", "full"])},
    default_args={
        "owner": "evgenii_gurin",
        "retries": 0,
        "execution_timeout": timedelta(hours=8),
    },
    tags=["skillbox", "nyc-taxi", "dataproc", "final"],
) as dag:
    validate_config = PythonOperator(
        task_id="validate_config",
        python_callable=validate_runtime_values,
    )

    check_manifest = PythonOperator(
        task_id="check_manifest",
        python_callable=check_source_manifest,
    )

    create_cluster = TemplatedCreateClusterOperator(
        task_id="create_cluster",
        connection_id=CONNECTION_ID,
        folder_id=FOLDER_ID,
        cluster_name="skillbox-de-final-{{ dag_run.logical_date.strftime('%Y%m%d-%H%M%S') }}",
        cluster_description="Temporary Spark cluster for Skillbox DE final",
        cluster_image_version="2.1",
        ssh_public_keys=[SSH_PUBLIC_KEY],
        subnet_id=SUBNET_ID,
        services=["YARN", "SPARK"],
        s3_bucket=WORK_BUCKET,
        zone="ru-central1-b",
        service_account_id=DATAPROC_SA_ID,
        security_group_ids=[SECURITY_GROUP_ID],
        environment="PRODUCTION",
        execution_timeout=timedelta(minutes=20),
        masternode_resource_preset="s2.small",
        masternode_disk_type="network-hdd",
        masternode_disk_size=50,
        datanode_count=0,
        computenode_resource_preset=COMPUTE_PRESET,
        computenode_disk_type="network-hdd",
        computenode_disk_size=145,
        computenode_count=COMPUTE_NODE_COUNT,
        enable_ui_proxy=True,
        labels={"project": "de-final", "temporary": "true"},
    )

    def pyspark_task(task_id: str, module_name: str, args: list[str]) -> TemplatedPysparkOperator:
        return TemplatedPysparkOperator(
            task_id=task_id,
            connection_id=CONNECTION_ID,
            cluster_id=CLUSTER_ID,
            name=f"nyc-taxi-{task_id}-{RUN_ID}",
            main_python_file_uri=f"{CODE_ROOT}/jobs/{module_name}.py",
            python_file_uris=[PACKAGE_URI],
            args=args,
            properties=JOB_PROPERTIES,
        )

    profile_raw = pyspark_task("profile_raw", "profile_raw", COMMON_ARGS)
    build_silver = pyspark_task("build_silver", "build_silver", COMMON_ARGS)
    validate_silver = pyspark_task("validate_silver", "validate_silver", COMMON_ARGS)
    build_gold = pyspark_task("build_gold", "build_gold", COMMON_ARGS)
    publish_clickhouse = pyspark_task(
        "publish_clickhouse", "publish_clickhouse", CLICKHOUSE_ARGS
    )
    validate_results = pyspark_task("validate_results", "validate_results", CLICKHOUSE_ARGS)

    delete_cluster = SafeDeleteClusterOperator(
        task_id="delete_cluster",
        connection_id=CONNECTION_ID,
        cluster_id=CLUSTER_ID,
        trigger_rule=TriggerRule.ALL_DONE,
        execution_timeout=timedelta(minutes=30),
    )

    validate_config >> check_manifest >> create_cluster
    create_cluster >> profile_raw >> build_silver >> validate_silver >> build_gold
    build_gold >> publish_clickhouse >> validate_results
    [
        create_cluster,
        profile_raw,
        build_silver,
        validate_silver,
        build_gold,
        publish_clickhouse,
        validate_results,
    ] >> delete_cluster
