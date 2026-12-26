"""Small Spark helpers kept separate from pure domain modules."""

from __future__ import annotations

import json
from typing import Any

from nyc_taxi.config import ProjectConfig, run_prefix
from nyc_taxi.schema import CANONICAL_ALIASES, build_rename_map


def create_spark_session(app_name: str) -> Any:
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError("PySpark is required to execute cloud jobs") from exc
    return SparkSession.builder.appName(app_name).getOrCreate()


def configure_spark(spark: Any, config: ProjectConfig) -> None:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", str(config.spark.shuffle_partitions))
    spark.conf.set("spark.sql.parquet.filterPushdown", "true")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")


def list_parquet_files(spark: Any, uri: str) -> list[str]:
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    iterator = filesystem.listFiles(path, True)
    result: list[str] = []
    while iterator.hasNext():
        item = iterator.next().getPath().toString()
        if item.lower().endswith(".parquet"):
            result.append(item)
    return sorted(result)


def select_source_files(
    files: list[str],
    *,
    run_mode: str,
    config: ProjectConfig,
) -> list[str]:
    if run_mode == "full":
        expected = config.spark.expected_full_file_count
        if len(files) != expected:
            raise RuntimeError(f"Full run requires {expected} Parquet files, found {len(files)}")
        return files
    required = config.spark.sample_file_count
    if len(files) < required:
        raise RuntimeError(f"Sample run requires at least {required} Parquet files")
    if required == 1:
        return [files[0]]
    last_index = len(files) - 1
    indices = [index * last_index // (required - 1) for index in range(required)]
    return [files[index] for index in indices]


def canonicalize_dataframe(dataframe: Any) -> Any:
    from pyspark.sql import functions as F

    rename_map = build_rename_map(dataframe.columns)
    expressions = [F.col(source).alias(target) for source, target in rename_map.items()]
    return dataframe.select(*expressions)


def add_missing_columns(dataframe: Any, columns: dict[str, str]) -> Any:
    from pyspark.sql import functions as F

    result = dataframe
    for name, data_type in columns.items():
        if name not in result.columns:
            result = result.withColumn(name, F.lit(None).cast(data_type))
    return result


def write_json_report(spark: Any, uri: str, report: dict[str, Any]) -> None:
    payload = json.dumps(report, ensure_ascii=False, sort_keys=True, default=str)
    spark.createDataFrame([(payload,)], ["value"]).coalesce(1).write.mode("overwrite").text(uri)


def read_json_report(spark: Any, uri: str) -> dict[str, Any]:
    rows = spark.read.text(uri).take(2)
    if len(rows) != 1:
        raise RuntimeError(f"Expected one JSON report at {uri}, got {len(rows)}")
    return json.loads(rows[0]["value"])


def metric_uri(config: ProjectConfig, run_id: str, name: str) -> str:
    return f"{run_prefix(config, run_id)}/metrics/{name}"


def data_uri(config: ProjectConfig, run_id: str, layer: str, name: str) -> str:
    return f"{run_prefix(config, run_id)}/{layer}/{name}"


def read_text_objects(spark: Any, uri: str) -> list[tuple[str, str]]:
    return sorted(spark.sparkContext.wholeTextFiles(uri).collect())


def known_canonical_columns() -> tuple[str, ...]:
    return tuple(CANONICAL_ALIASES)


def stop_spark(spark: Any) -> None:
    try:
        spark.stop()
    except Exception:
        pass
