"""Publish compact Gold marts and run metrics to ClickHouse."""

from __future__ import annotations

from datetime import datetime, timezone

from nyc_taxi.clickhouse import (
    ClickHouseHttpClient,
    credentials_from_config,
    split_sql_statements,
)
from nyc_taxi.config import load_config, parse_common_args
from nyc_taxi.gold import MART_NAMES
from nyc_taxi.spark_utils import (
    configure_spark,
    create_spark_session,
    data_uri,
    metric_uri,
    read_json_report,
    read_text_objects,
    stop_spark,
    write_json_report,
)


def main() -> None:
    args = parse_common_args(include_clickhouse=True)
    spark = create_spark_session("nyc-taxi-publish-clickhouse")
    try:
        config = load_config(args.config_uri, spark)
        config.validate(allow_placeholders=False)
        configure_spark(spark, config)
        credentials = credentials_from_config(
            config,
            host_override=args.clickhouse_host,
            secret_id_override=args.clickhouse_secret_id,
        )
        client = ClickHouseHttpClient(credentials)
        for _, sql_text in read_text_objects(spark, config.storage.ddl_uri):
            for statement in split_sql_statements(sql_text):
                client.execute(statement)

        database = config.clickhouse.database
        inserted_counts: dict[str, int] = {}
        for name in MART_NAMES:
            table = f"{database}.{name}"
            client.execute(
                f"ALTER TABLE {table} DELETE WHERE run_id = '{args.run_id}' "
                "SETTINGS mutations_sync=2"
            )
            frame = spark.read.parquet(data_uri(config, args.run_id, "gold", name))
            rows = (row.asDict(recursive=True) for row in frame.toLocalIterator())
            inserted = client.insert_rows(table, rows, batch_size=config.clickhouse.batch_size)
            if inserted == 0:
                raise RuntimeError(f"No rows published to {table}")
            inserted_counts[name] = inserted

        profile = read_json_report(spark, metric_uri(config, args.run_id, "profile_raw"))
        quality = read_json_report(spark, metric_uri(config, args.run_id, "quality"))
        published_at = datetime.now(timezone.utc)
        started_at = datetime.fromisoformat(str(profile["created_at"]).replace("Z", "+00:00"))
        client.execute(
            f"ALTER TABLE {database}.quality_metrics DELETE WHERE run_id = '{args.run_id}' "
            "SETTINGS mutations_sync=2"
        )
        quality_rows = [
            {
                "run_id": args.run_id,
                "metric_name": "rejected_ratio",
                "metric_value": float(quality["rejected_ratio"]),
                "threshold": config.quality.max_rejected_ratio,
                "status": "pass",
                "measured_at": published_at,
            },
            {
                "run_id": args.run_id,
                "metric_name": "source_file_count",
                "metric_value": float(profile["selected_file_count"]),
                "threshold": float(
                    config.spark.expected_full_file_count
                    if args.run_mode == "full"
                    else config.spark.sample_file_count
                ),
                "status": "pass",
                "measured_at": published_at,
            },
            {
                "run_id": args.run_id,
                "metric_name": "duplicate_rows_after_dedup",
                "metric_value": float(quality["output_duplicate_keys"]),
                "threshold": 0.0,
                "status": "pass" if int(quality["output_duplicate_keys"]) == 0 else "fail",
                "measured_at": published_at,
            },
        ]
        client.insert_rows(
            f"{database}.quality_metrics",
            quality_rows,
            batch_size=config.clickhouse.batch_size,
        )
        client.execute(
            f"ALTER TABLE {database}.etl_runs DELETE WHERE run_id = '{args.run_id}' "
            "SETTINGS mutations_sync=2"
        )
        client.insert_rows(
            f"{database}.etl_runs",
            [
                {
                    "run_id": args.run_id,
                    "run_mode": args.run_mode,
                    "status": "published",
                    "source_file_count": int(profile["selected_file_count"]),
                    "raw_rows": int(quality["raw_rows"]),
                    "valid_rows": int(quality["valid_rows"]),
                    "rejected_rows": int(quality["rejected_rows"]),
                    "duplicate_rows": int(quality["duplicate_rows"]),
                    "started_at": started_at,
                    "published_at": published_at,
                }
            ],
            batch_size=1,
        )
        report = {
            "run_id": args.run_id,
            "run_mode": args.run_mode,
            "published_at": published_at.isoformat(),
            "inserted_counts": inserted_counts,
        }
        write_json_report(spark, metric_uri(config, args.run_id, "publish"), report)
        print(report)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
