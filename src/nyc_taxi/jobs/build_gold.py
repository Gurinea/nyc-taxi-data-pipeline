"""Build all analytical marts from the validated Silver fact."""

from __future__ import annotations

from datetime import datetime, timezone

from nyc_taxi.config import load_config, parse_common_args
from nyc_taxi.gold import MART_NAMES, build_gold_marts, load_zone_adjacency
from nyc_taxi.spark_utils import (
    configure_spark,
    create_spark_session,
    data_uri,
    metric_uri,
    stop_spark,
    write_json_report,
)


def main() -> None:
    from pyspark import StorageLevel

    args = parse_common_args()
    spark = create_spark_session("nyc-taxi-build-gold")
    try:
        config = load_config(args.config_uri, spark)
        config.validate(allow_placeholders=False)
        configure_spark(spark, config)
        fact = spark.read.parquet(data_uri(config, args.run_id, "silver", "fact_trip"))
        zones = spark.read.parquet(data_uri(config, args.run_id, "silver", "dim_zone"))
        adjacency = load_zone_adjacency(spark, config.storage.zone_adjacency_uri, config)
        marts = build_gold_marts(
            spark,
            fact,
            zones,
            adjacency,
            config,
            run_id=args.run_id,
            run_mode=args.run_mode,
        )
        row_counts: dict[str, int] = {}
        for name in MART_NAMES:
            frame = marts[name].persist(StorageLevel.MEMORY_AND_DISK)
            try:
                row_count = frame.count()
                if row_count == 0:
                    raise RuntimeError(f"Gold mart {name} is empty")
                frame.coalesce(1).write.mode("overwrite").parquet(
                    data_uri(config, args.run_id, "gold", name)
                )
                row_counts[name] = row_count
            finally:
                frame.unpersist()
        report = {
            "run_id": args.run_id,
            "run_mode": args.run_mode,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "mart_row_counts": row_counts,
        }
        write_json_report(spark, metric_uri(config, args.run_id, "gold"), report)
        print(report)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
