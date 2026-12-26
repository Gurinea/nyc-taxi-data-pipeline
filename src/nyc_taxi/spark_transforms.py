"""PySpark transformations for Silver and Gold layers."""

from __future__ import annotations

from typing import Any

from nyc_taxi.config import ProjectConfig
from nyc_taxi.schema import TRIP_KEY_FIELDS
from nyc_taxi.spark_utils import add_missing_columns


OPTIONAL_SOURCE_COLUMNS = {
    "trip_id": "string",
    "pickup_latitude": "double",
    "pickup_longitude": "double",
    "dropoff_latitude": "double",
    "dropoff_longitude": "double",
    "trip_type": "string",
    "fare_amount": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "improvement_surcharge": "double",
    "ehail_fee": "double",
    "vendor_id": "string",
    "rate_code_id": "string",
    "store_and_fwd_flag": "string",
}

FACT_COLUMNS = (
    "trip_key",
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_zone_id",
    "dropoff_zone_id",
    "pickup_latitude",
    "pickup_longitude",
    "dropoff_latitude",
    "dropoff_longitude",
    "passenger_count",
    "trip_distance",
    "payment_type",
    "trip_type",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "total_amount",
    "extra",
    "mta_tax",
    "improvement_surcharge",
    "ehail_fee",
    "vendor_id",
    "rate_code_id",
    "store_and_fwd_flag",
    "duration_minutes",
    "speed_mph",
    "trip_length_type",
    "pickup_date",
    "pickup_year",
    "pickup_month",
    "pickup_hour",
    "day_type",
    "airport_proxy",
)


def prepare_silver(dataframe: Any, config: ProjectConfig) -> Any:
    from pyspark.sql import functions as F

    df = add_missing_columns(dataframe, OPTIONAL_SOURCE_COLUMNS)
    casts = {
        "pickup_datetime": "timestamp",
        "dropoff_datetime": "timestamp",
        "pickup_zone_id": "int",
        "dropoff_zone_id": "int",
        "passenger_count": "int",
        "trip_distance": "double",
        "fare_amount": "double",
        "tip_amount": "double",
        "tolls_amount": "double",
        "total_amount": "double",
        "extra": "double",
        "mta_tax": "double",
        "improvement_surcharge": "double",
        "ehail_fee": "double",
        "pickup_latitude": "double",
        "pickup_longitude": "double",
        "dropoff_latitude": "double",
        "dropoff_longitude": "double",
    }
    for column, data_type in casts.items():
        df = df.withColumn(column, F.col(column).cast(data_type))

    for column in ("vendor_id", "rate_code_id", "store_and_fwd_flag"):
        df = df.withColumn(column, _clean_text(F.col(column)))
    df = df.withColumn("payment_type", _normalized_payment(F.col("payment_type")))
    df = df.withColumn("trip_type", _normalized_trip_type(F.col("trip_type")))
    hash_values = [F.coalesce(F.col(field).cast("string"), F.lit("")) for field in TRIP_KEY_FIELDS]
    provided_key = F.trim(F.coalesce(F.col("trip_id").cast("string"), F.lit("")))
    df = df.withColumn(
        "trip_key",
        F.when(F.length(provided_key) > 0, provided_key).otherwise(
            F.sha2(F.concat_ws("||", *hash_values), 256)
        ),
    )
    df = df.withColumn(
        "duration_minutes",
        (F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")) / 60.0,
    )
    df = df.withColumn(
        "speed_mph",
        F.when(
            F.col("duration_minutes") > 0,
            F.col("trip_distance") / (F.col("duration_minutes") / 60.0),
        ),
    )
    df = df.withColumn(
        "trip_length_type",
        F.when(F.col("trip_distance") <= config.analytics.short_trip_max_miles, "short")
        .when(F.col("trip_distance") > config.analytics.long_trip_min_miles, "long")
        .otherwise("medium"),
    )
    df = (
        df.withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("pickup_year", F.year("pickup_datetime"))
        .withColumn("pickup_month", F.month("pickup_datetime"))
        .withColumn("pickup_hour", F.hour("pickup_datetime"))
        .withColumn(
            "day_type",
            F.when(F.dayofweek("pickup_datetime").isin(1, 7), "weekend").otherwise("weekday"),
        )
        .withColumn(
            "airport_proxy",
            F.coalesce(
                F.col("pickup_zone_id").isin(1, 132, 138)
                | F.col("dropoff_zone_id").isin(1, 132, 138)
                | F.col("rate_code_id").cast("string").isin("2", "3"),
                F.lit(False),
            ),
        )
    )
    return df.withColumn("quality_reasons", quality_reason_array(config))


def quality_reason_array(config: ProjectConfig) -> Any:
    from pyspark.sql import functions as F

    q = config.quality
    missing_passenger_reason = (
        F.when(F.col("passenger_count").isNull(), F.lit("missing_passenger_count"))
        if q.require_passenger_count
        else F.lit(None).cast("string")
    )
    candidates = F.array(
        F.when(F.col("pickup_datetime").isNull(), F.lit("missing_pickup_datetime")),
        F.when(F.col("dropoff_datetime").isNull(), F.lit("missing_dropoff_datetime")),
        F.when(
            F.col("pickup_year").isNotNull()
            & ~F.col("pickup_year").between(q.min_year, q.max_year),
            F.lit("pickup_year_out_of_range"),
        ),
        F.when(F.col("duration_minutes") <= 0, F.lit("non_positive_duration")),
        F.when(
            F.col("duration_minutes") > q.max_duration_hours * 60,
            F.lit("duration_too_large"),
        ),
        F.when(
            F.col("trip_distance").isNull()
            | F.isnan("trip_distance")
            | (F.abs(F.col("trip_distance")) == F.lit(float("inf"))),
            F.lit("missing_trip_distance"),
        ),
        F.when(F.col("trip_distance") < 0, F.lit("negative_trip_distance")),
        F.when(
            F.col("trip_distance") > q.max_distance_miles,
            F.lit("trip_distance_too_large"),
        ),
        F.when(F.col("speed_mph") > q.max_speed_mph, F.lit("speed_too_large")),
        missing_passenger_reason,
        F.when(
            F.col("passenger_count").isNotNull()
            & ~F.col("passenger_count").between(q.min_passenger_count, q.max_passenger_count),
            F.lit("passenger_count_out_of_range"),
        ),
        F.when(
            F.col("pickup_zone_id").isNull() | (F.col("pickup_zone_id") <= 0),
            F.lit("invalid_pickup_zone_id"),
        ),
        F.when(
            F.col("dropoff_zone_id").isNull() | (F.col("dropoff_zone_id") <= 0),
            F.lit("invalid_dropoff_zone_id"),
        ),
        F.when(
            F.col("total_amount").isNull()
            | F.isnan("total_amount")
            | (F.abs(F.col("total_amount")) == F.lit(float("inf"))),
            F.lit("missing_total_amount"),
        ),
        F.when(F.col("total_amount") < 0, F.lit("negative_total_amount")),
    )
    return F.filter(candidates, lambda value: value.isNotNull())


def load_zone_dimension(spark: Any, uri: str) -> Any:
    from pyspark.sql import functions as F

    source = spark.read.option("header", True).option("inferSchema", True).csv(uri)
    normalized = {column.lower().replace(" ", "_"): column for column in source.columns}
    location = normalized.get("locationid") or normalized.get("location_id")
    borough = normalized.get("borough")
    zone = normalized.get("zone")
    service = normalized.get("service_zone")
    if not all((location, borough, zone)):
        raise RuntimeError("Zone lookup must contain LocationID, Borough and Zone")
    service_expr = F.col(service).cast("string") if service else F.lit(None).cast("string")
    return source.select(
        F.col(location).cast("int").alias("zone_id"),
        F.col(borough).cast("string").alias("borough"),
        F.col(zone).cast("string").alias("zone_name"),
        service_expr.alias("service_zone"),
    ).dropDuplicates(["zone_id"])


def _normalized_payment(column: Any) -> Any:
    from pyspark.sql import functions as F

    value = _clean_text(column)
    return (
        F.when(value.isin("1", "credit", "credit card", "credit_card", "card"), "credit_card")
        .when(value.isin("2", "cash"), "cash")
        .when(value.isin("3", "no charge", "no_charge"), "no_charge")
        .when(value.isin("4", "dispute"), "dispute")
        .when(value.isin("5", "unknown"), "unknown")
        .when(value.isin("6", "voided trip", "voided_trip"), "voided_trip")
        .otherwise(F.coalesce(value, F.lit("unknown")))
    )


def _normalized_trip_type(column: Any) -> Any:
    from pyspark.sql import functions as F

    value = _clean_text(column)
    return (
        F.when(value.isin("1", "street hail", "street_hail"), "street_hail")
        .when(value.isin("2", "dispatch"), "dispatch")
        .when(value.isin("yellow", "green", "uber", "fhv"), value)
        .otherwise(F.coalesce(value, F.lit("unknown")))
    )


def _clean_text(column: Any) -> Any:
    from pyspark.sql import functions as F

    value = F.trim(column.cast("string"))
    value = F.regexp_replace(value, r'''^[\"']+|[\"']+$''', "")
    return F.lower(F.trim(value))
