"""Fail the DAG unless every required ClickHouse result is present."""

from __future__ import annotations

from datetime import datetime, timezone

from nyc_taxi.clickhouse import ClickHouseHttpClient, credentials_from_config
from nyc_taxi.config import load_config, parse_common_args
from nyc_taxi.gold import MART_NAMES
from nyc_taxi.spark_utils import (
    configure_spark,
    create_spark_session,
    metric_uri,
    stop_spark,
    write_json_report,
)


def main() -> None:
    args = parse_common_args(include_clickhouse=True)
    spark = create_spark_session("nyc-taxi-validate-results")
    try:
        config = load_config(args.config_uri, spark)
        config.validate(allow_placeholders=False)
        configure_spark(spark, config)
        client = ClickHouseHttpClient(
            credentials_from_config(
                config,
                host_override=args.clickhouse_host,
                secret_id_override=args.clickhouse_secret_id,
            )
        )
        database = config.clickhouse.database
        counts: dict[str, int] = {}
        for name in MART_NAMES:
            payload = client.query_json(
                f"SELECT count() AS row_count FROM {database}.{name} "
                f"WHERE run_id = '{args.run_id}'"
            )
            count = int(payload["data"][0]["row_count"])
            if count <= 0:
                raise RuntimeError(f"ClickHouse mart {name} is empty for {args.run_id}")
            counts[name] = count
        status_payload = client.query_json(
            f"SELECT status, run_mode, source_file_count, raw_rows, valid_rows "
            f"FROM {database}.etl_runs WHERE run_id = '{args.run_id}' "
            "ORDER BY published_at DESC LIMIT 1"
        )
        if not status_payload.get("data"):
            raise RuntimeError("ETL run record is missing")
        run = status_payload["data"][0]
        if run["status"] != "published":
            raise RuntimeError("ETL run has not reached published status")
        if run["run_mode"] != args.run_mode:
            raise RuntimeError("ETL run mode does not match the DAG run")
        expected_files = (
            config.spark.expected_full_file_count
            if args.run_mode == "full"
            else config.spark.sample_file_count
        )
        if int(run["source_file_count"]) != expected_files:
            raise RuntimeError(
                f"ETL run contains {run['source_file_count']} files; expected {expected_files}"
            )
        if int(run["raw_rows"]) <= 0 or int(run["valid_rows"]) <= 0:
            raise RuntimeError("ETL run row counts must be positive")
        quality_payload = client.query_json(
            f"SELECT count() AS metric_count, countIf(status != 'pass') AS failed_count "
            f"FROM {database}.quality_metrics WHERE run_id = '{args.run_id}'"
        )
        quality_status = quality_payload["data"][0]
        if int(quality_status["metric_count"]) != 3:
            raise RuntimeError("ETL run must publish exactly three quality metrics")
        if int(quality_status["failed_count"]) != 0:
            raise RuntimeError("ETL run contains failed quality metrics")
        report = {
            "run_id": args.run_id,
            "run_mode": args.run_mode,
            "validated_at": datetime.now(timezone.utc).isoformat(),
            "mart_row_counts": counts,
            "quality_metric_count": int(quality_status["metric_count"]),
            "status": "passed",
        }
        write_json_report(spark, metric_uri(config, args.run_id, "validation"), report)
        print(report)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
