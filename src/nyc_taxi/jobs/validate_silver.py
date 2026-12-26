"""Validate Silver keys on fresh local disks and build compact dimensions."""

from __future__ import annotations

from datetime import datetime, timezone

from nyc_taxi.config import load_config, parse_common_args
from nyc_taxi.quality import QualitySummary, assert_publishable
from nyc_taxi.spark_transforms import load_zone_dimension
from nyc_taxi.spark_utils import (
    configure_spark,
    create_spark_session,
    data_uri,
    metric_uri,
    read_json_report,
    stop_spark,
    write_json_report,
)


def main() -> None:
    from pyspark.sql import functions as F

    args = parse_common_args()
    spark = create_spark_session("nyc-taxi-validate-silver")
    try:
        config = load_config(args.config_uri, spark)
        config.validate(allow_placeholders=False)
        configure_spark(spark, config)

        fact_uri = data_uri(config, args.run_id, "silver", "fact_trip")
        fact = spark.read.parquet(fact_uri)
        base = read_json_report(spark, metric_uri(config, args.run_id, "silver_base"))

        key_counts = fact.select("trip_key").groupBy("trip_key").count()
        key_metrics = key_counts.agg(
            F.sum("count").alias("fact_rows"),
            F.sum(F.when(F.col("count") > 1, F.col("count") - 1).otherwise(0)).alias(
                "duplicate_rows"
            ),
            F.sum(F.when(F.col("count") > 1, 1).otherwise(0)).alias(
                "output_duplicate_keys"
            ),
        ).first()

        fact_rows = int(key_metrics["fact_rows"] or 0)
        expected_rows = int(base["valid_rows"])
        duplicate_rows = int(key_metrics["duplicate_rows"] or 0)
        output_duplicate_keys = int(key_metrics["output_duplicate_keys"] or 0)
        observed_years = tuple(int(year) for year in base["observed_years"])
        summary = QualitySummary(
            raw_rows=int(base["raw_rows"]),
            valid_rows=fact_rows,
            rejected_rows=int(base["rejected_rows"]),
            duplicate_rows=duplicate_rows,
            observed_years=observed_years,
            output_duplicate_keys=output_duplicate_keys,
        )
        report = {
            "run_id": args.run_id,
            "run_mode": args.run_mode,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "raw_rows": summary.raw_rows,
            "valid_rows": summary.valid_rows,
            "expected_valid_rows": expected_rows,
            "row_count_matches": fact_rows == expected_rows,
            "rejected_rows": summary.rejected_rows,
            "duplicate_rows": duplicate_rows,
            "output_duplicate_keys": output_duplicate_keys,
            "rejected_ratio": summary.rejected_ratio,
            "observed_years": list(observed_years),
        }
        write_json_report(spark, metric_uri(config, args.run_id, "quality"), report)
        if fact_rows != expected_rows:
            raise RuntimeError(
                f"Silver fact row count mismatch: expected {expected_rows}, got {fact_rows}"
            )
        assert_publishable(summary, config.quality, run_mode=args.run_mode)

        dimensions = {
            "dim_date": (
                fact.select("pickup_date", "pickup_year", "pickup_month")
                .dropDuplicates(["pickup_date"])
                .withColumn("day_of_month", F.dayofmonth("pickup_date"))
                .withColumn("day_of_week", F.dayofweek("pickup_date"))
                .withColumn("week_of_year", F.weekofyear("pickup_date"))
                .withColumn("quarter", F.quarter("pickup_date"))
                .withColumn("is_weekend", F.dayofweek("pickup_date").isin(1, 7))
            ),
            "dim_time": (
                fact.select("pickup_hour")
                .dropDuplicates(["pickup_hour"])
                .withColumn(
                    "day_part",
                    F.when(F.col("pickup_hour").between(5, 11), "morning")
                    .when(F.col("pickup_hour").between(12, 16), "afternoon")
                    .when(F.col("pickup_hour").between(17, 21), "evening")
                    .otherwise("night"),
                )
            ),
            "dim_payment_type": fact.select("payment_type").dropDuplicates(),
            "dim_trip_type": fact.select("trip_type", "trip_length_type").dropDuplicates(),
            "dim_zone": load_zone_dimension(spark, config.storage.zone_lookup_uri),
        }
        for name, frame in dimensions.items():
            frame.write.mode("overwrite").parquet(
                data_uri(config, args.run_id, "silver", name)
            )
        print(report)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
