"""Inspect source file count, schema and raw row count."""

from __future__ import annotations

from datetime import datetime, timezone

from nyc_taxi.config import load_config, parse_common_args
from nyc_taxi.schema import schema_report
from nyc_taxi.spark_utils import (
    configure_spark,
    create_spark_session,
    list_parquet_files,
    metric_uri,
    select_source_files,
    stop_spark,
    write_json_report,
)


def main() -> None:
    args = parse_common_args()
    spark = create_spark_session("nyc-taxi-profile-raw")
    try:
        config = load_config(args.config_uri, spark)
        config.validate(allow_placeholders=False)
        configure_spark(spark, config)
        all_files = list_parquet_files(spark, config.storage.raw_uri)
        selected_files = select_source_files(all_files, run_mode=args.run_mode, config=config)
        # The full row count is calculated once in build_silver. Here we only
        # probe one real file to validate the physical source schema cheaply.
        raw = spark.read.parquet(selected_files[0])
        report = {
            "run_id": args.run_id,
            "run_mode": args.run_mode,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "available_file_count": len(all_files),
            "selected_file_count": len(selected_files),
            "probe_file": selected_files[0],
            "schema_json": raw.schema.json(),
            **schema_report(raw.columns),
        }
        write_json_report(spark, metric_uri(config, args.run_id, "profile_raw"), report)
        print(report)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
