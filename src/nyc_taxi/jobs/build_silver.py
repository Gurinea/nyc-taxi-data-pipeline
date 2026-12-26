"""Build quarantine, base quality metrics and the partitioned Silver fact."""

from __future__ import annotations

from datetime import datetime, timezone

from nyc_taxi.config import load_config, parse_common_args
from nyc_taxi.quality import QualitySummary, assert_publishable
from nyc_taxi.spark_transforms import FACT_COLUMNS, prepare_silver
from nyc_taxi.spark_utils import (
    canonicalize_dataframe,
    configure_spark,
    create_spark_session,
    data_uri,
    list_parquet_files,
    metric_uri,
    select_source_files,
    stop_spark,
    write_json_report,
)


def main() -> None:
    from pyspark.sql import functions as F

    args = parse_common_args()
    spark = create_spark_session("nyc-taxi-build-silver")
    try:
        config = load_config(args.config_uri, spark)
        config.validate(allow_placeholders=False)
        configure_spark(spark, config)
        files = select_source_files(
            list_parquet_files(spark, config.storage.raw_uri),
            run_mode=args.run_mode,
            config=config,
        )
        canonical = canonicalize_dataframe(spark.read.parquet(*files))
        prepared = prepare_silver(canonical, config)
        invalid = prepared.where(F.size("quality_reasons") > 0)
        valid_before_dedup = prepared.where(F.size("quality_reasons") == 0).drop("quality_reasons")
        counts = prepared.agg(
            F.count("*").alias("raw_rows"),
            F.sum(F.when(F.size("quality_reasons") > 0, 1).otherwise(0)).alias(
                "rejected_rows"
            ),
            F.collect_set(
                F.when(F.size("quality_reasons") == 0, F.col("pickup_year"))
            ).alias("observed_years"),
        ).first()
        raw_rows = int(counts["raw_rows"])
        rejected_rows = int(counts["rejected_rows"] or 0)
        valid_rows = raw_rows - rejected_rows
        observed_years = tuple(sorted(int(year) for year in counts["observed_years"] or []))

        # The exact duplicate check runs in a separate Spark application. This
        # keeps the full-row partition shuffle and the key-only shuffle from
        # occupying the same local disks.
        base_summary = QualitySummary(
            raw_rows=raw_rows,
            valid_rows=valid_rows,
            rejected_rows=rejected_rows,
            duplicate_rows=0,
            observed_years=observed_years,
            output_duplicate_keys=0,
        )
        base_report = {
            "run_id": args.run_id,
            "run_mode": args.run_mode,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "raw_rows": raw_rows,
            "valid_rows": valid_rows,
            "rejected_rows": rejected_rows,
            "rejected_ratio_before_duplicate_check": (
                rejected_rows / raw_rows if raw_rows else 1.0
            ),
            "observed_years": list(observed_years),
            "duplicate_validation": "pending",
        }
        write_json_report(spark, metric_uri(config, args.run_id, "silver_base"), base_report)
        assert_publishable(base_summary, config.quality, run_mode=args.run_mode)

        invalid.write.mode("overwrite").parquet(
            data_uri(config, args.run_id, "quarantine", "trips")
        )
        fact_uri = data_uri(config, args.run_id, "silver", "fact_trip")
        fact = valid_before_dedup.select(*FACT_COLUMNS)
        (
            fact.repartition(config.spark.output_partitions, "pickup_year", "pickup_month")
            .write.mode("overwrite")
            .partitionBy("pickup_year", "pickup_month")
            .parquet(fact_uri)
        )
        print(base_report)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
