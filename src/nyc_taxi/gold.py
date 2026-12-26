"""Gold mart builders expressed with Spark SQL functions."""

from __future__ import annotations

from typing import Any

from nyc_taxi.config import ProjectConfig


MART_NAMES = (
    "mart_zone_demand",
    "mart_peak_hours",
    "mart_trip_distribution",
    "mart_peak_hours_by_trip_length",
    "mart_top_zones_by_trip_type",
    "mart_payment_by_trip_type",
    "mart_payment_trend",
    "mart_rideshare_candidates",
    "mart_business_case",
)


def build_gold_marts(
    spark: Any,
    fact: Any,
    zones: Any,
    adjacency: Any,
    config: ProjectConfig,
    *,
    run_id: str,
    run_mode: str,
) -> dict[str, Any]:
    marts = {
        "mart_zone_demand": _zone_demand(fact, zones),
        "mart_peak_hours": _peak_hours(fact),
        "mart_trip_distribution": _trip_distribution(fact),
        "mart_peak_hours_by_trip_length": _peak_hours_by_length(fact),
        "mart_top_zones_by_trip_type": _top_zones_by_length(fact, zones),
        "mart_payment_by_trip_type": _payment_by_length(fact),
        "mart_payment_trend": _payment_trend(fact),
    }
    rideshare = _rideshare_candidates(fact, adjacency, config)
    marts["mart_rideshare_candidates"] = rideshare
    marts["mart_business_case"] = _business_case(spark, fact, rideshare, config)
    return {
        name: _with_run(frame, run_id=run_id, run_mode=run_mode)
        for name, frame in marts.items()
    }


def load_zone_adjacency(spark: Any, uri: str, config: ProjectConfig) -> Any:
    from pyspark.sql import functions as F

    frame = spark.read.option("header", True).option("inferSchema", True).csv(uri)
    normalized = {column.lower().replace(" ", "_"): column for column in frame.columns}
    source = normalized.get("zone_id")
    neighbor = normalized.get("nearby_zone_id") or normalized.get("neighbor_zone_id")
    distance = normalized.get("distance_km")
    relation = normalized.get("relation")
    cluster = normalized.get("zone_cluster_id")
    if not source or not neighbor or not distance or not relation or not cluster:
        raise RuntimeError(
            "Adjacency CSV must contain zone_id, nearby_zone_id, distance_km, "
            "relation and zone_cluster_id"
        )
    return (
        frame.select(
            F.col(source).cast("int").alias("zone_id"),
            F.col(neighbor).cast("int").alias("nearby_zone_id"),
            F.col(distance).cast("double").alias("distance_km"),
            F.lower(F.trim(F.col(relation).cast("string"))).alias("relation"),
            F.col(cluster).cast("int").alias("zone_cluster_id"),
        )
        .where(
            F.col("relation").isin("same", "touching")
            | (F.col("distance_km") <= config.analytics.nearby_zone_max_km)
        )
        .dropDuplicates(["zone_id", "nearby_zone_id"])
    )


def _zone_demand(fact: Any, zones: Any) -> Any:
    from pyspark.sql import Window, functions as F

    pickup = fact.groupBy(F.col("pickup_zone_id").alias("zone_id")).agg(
        F.count("*").alias("trip_count")
    ).withColumn("direction", F.lit("pickup"))
    dropoff = fact.groupBy(F.col("dropoff_zone_id").alias("zone_id")).agg(
        F.count("*").alias("trip_count")
    ).withColumn("direction", F.lit("dropoff"))
    combined = pickup.unionByName(dropoff).join(F.broadcast(zones), "zone_id", "left")
    ranking = Window.partitionBy("direction").orderBy(F.desc("trip_count"), F.asc("zone_id"))
    return combined.withColumn("rank_overall", F.row_number().over(ranking)).select(
        "direction",
        "zone_id",
        "borough",
        "zone_name",
        "service_zone",
        "trip_count",
        "rank_overall",
    )


def _peak_hours(fact: Any) -> Any:
    from pyspark.sql import Window, functions as F

    grouped = fact.groupBy("day_type", "pickup_hour").agg(
        F.count("*").alias("trip_count"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("total_amount").alias("avg_total_amount"),
    )
    ranking = Window.partitionBy("day_type").orderBy(F.desc("trip_count"), F.asc("pickup_hour"))
    return grouped.withColumn("rank_within_day_type", F.row_number().over(ranking))


def _trip_distribution(fact: Any) -> Any:
    from pyspark.sql import functions as F

    return fact.groupBy(
        "pickup_year",
        "trip_length_type",
        "day_type",
        "airport_proxy",
    ).agg(
        F.count("*").alias("trip_count"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("duration_minutes").alias("avg_duration_minutes"),
        F.avg("total_amount").alias("avg_total_amount"),
    )


def _peak_hours_by_length(fact: Any) -> Any:
    from pyspark.sql import Window, functions as F

    grouped = fact.groupBy("trip_length_type", "pickup_hour").agg(
        F.count("*").alias("trip_count")
    )
    ranking = Window.partitionBy("trip_length_type").orderBy(
        F.desc("trip_count"), F.asc("pickup_hour")
    )
    return grouped.withColumn("rank_within_type", F.row_number().over(ranking))


def _top_zones_by_length(fact: Any, zones: Any) -> Any:
    from pyspark.sql import Window, functions as F

    pickup = fact.groupBy(
        "trip_length_type", F.col("pickup_zone_id").alias("zone_id")
    ).agg(F.count("*").alias("trip_count")).withColumn("direction", F.lit("pickup"))
    dropoff = fact.groupBy(
        "trip_length_type", F.col("dropoff_zone_id").alias("zone_id")
    ).agg(F.count("*").alias("trip_count")).withColumn("direction", F.lit("dropoff"))
    combined = pickup.unionByName(dropoff)
    ranking = Window.partitionBy("trip_length_type", "direction").orderBy(
        F.desc("trip_count"), F.asc("zone_id")
    )
    return (
        combined.withColumn("rank_within_segment", F.row_number().over(ranking))
        .where(F.col("rank_within_segment") <= 3)
        .join(F.broadcast(zones), "zone_id", "left")
        .select(
            "trip_length_type",
            "direction",
            "zone_id",
            "borough",
            "zone_name",
            "trip_count",
            "rank_within_segment",
        )
    )


def _payment_by_length(fact: Any) -> Any:
    from pyspark.sql import Window, functions as F

    grouped = fact.groupBy("trip_length_type", "payment_type").agg(
        F.count("*").alias("trip_count")
    )
    total = F.sum("trip_count").over(Window.partitionBy("trip_length_type"))
    return grouped.withColumn("payment_share", F.col("trip_count") / total)


def _payment_trend(fact: Any) -> Any:
    from pyspark.sql import Window, functions as F

    grouped = fact.groupBy("pickup_year", "payment_type").agg(F.count("*").alias("trip_count"))
    total = F.sum("trip_count").over(Window.partitionBy("pickup_year"))
    return grouped.withColumn("payment_share", F.col("trip_count") / total)


def _rideshare_candidates(fact: Any, adjacency: Any, config: ProjectConfig) -> Any:
    from pyspark.sql import functions as F

    zone_clusters = adjacency.select("zone_id", "zone_cluster_id").dropDuplicates(["zone_id"])
    pickup_clusters = zone_clusters.select(
        F.col("zone_id").alias("pickup_zone_id"),
        F.col("zone_cluster_id").alias("pickup_zone_cluster_id"),
    )
    dropoff_clusters = zone_clusters.select(
        F.col("zone_id").alias("dropoff_zone_id"),
        F.col("zone_cluster_id").alias("dropoff_zone_cluster_id"),
    )
    nearby_short = (
        fact.where(F.col("trip_length_type") == "short")
        .join(F.broadcast(pickup_clusters), "pickup_zone_id", "inner")
        .join(F.broadcast(dropoff_clusters), "dropoff_zone_id", "inner")
        .withColumn(
            "window_start",
            F.window(
                "pickup_datetime",
                f"{config.analytics.rideshare_window_minutes} minutes",
            ).getField("start"),
        )
    )
    grouped = nearby_short.groupBy(
        "pickup_year",
        "pickup_month",
        "window_start",
        "pickup_zone_cluster_id",
        "dropoff_zone_cluster_id",
    ).agg(F.count("*").alias("source_trip_count"))
    paired = grouped.withColumn("candidate_pairs", F.floor(F.col("source_trip_count") / 2)).withColumn(
        "candidate_trips", F.col("candidate_pairs") * 2
    )
    return paired.groupBy("pickup_year", "pickup_month").agg(
        F.sum("candidate_pairs").cast("long").alias("candidate_pairs"),
        F.sum("candidate_trips").cast("long").alias("candidate_trips"),
        F.sum("source_trip_count").cast("long").alias("source_trip_count"),
    ).withColumn(
        "candidate_share",
        F.when(F.col("source_trip_count") > 0, F.col("candidate_trips") / F.col("source_trip_count"))
        .otherwise(F.lit(0.0)),
    )


def _business_case(spark: Any, fact: Any, rideshare: Any, config: ProjectConfig) -> Any:
    from pyspark.sql import functions as F

    total = fact.agg(F.count("*").cast("double").alias("total_trips"))
    candidates = rideshare.agg(
        F.coalesce(F.sum("candidate_trips"), F.lit(0)).cast("double").alias(
            "data_candidate_trips"
        )
    )
    scenarios = spark.createDataFrame(
        [(float(value),) for value in config.analytics.savings_scenarios_usd],
        ["savings_per_avoided_trip"],
    )
    frame = total.crossJoin(candidates).crossJoin(scenarios)
    potential = F.least(
        F.col("data_candidate_trips"),
        F.col("total_trips") * F.lit(config.analytics.potential_share),
    )
    accepted = potential * F.lit(config.analytics.acceptance_share)
    individual = potential - accepted
    avoided = accepted / 2.0
    discount = accepted * F.lit(config.analytics.group_discount_usd)
    surcharge = individual * F.lit(config.analytics.individual_surcharge_usd)
    savings = avoided * F.col("savings_per_avoided_trip")
    break_even = F.when(avoided > 0, F.greatest(F.lit(0.0), (discount - surcharge) / avoided)).otherwise(
        F.lit(0.0)
    )
    return frame.select(
        "savings_per_avoided_trip",
        "total_trips",
        "data_candidate_trips",
        potential.alias("capped_potential_trips"),
        accepted.alias("accepted_passengers"),
        individual.alias("individual_passengers"),
        avoided.alias("avoided_rides"),
        discount.alias("discount_cost"),
        surcharge.alias("surcharge_revenue"),
        savings.alias("operational_savings"),
        (savings + surcharge - discount).alias("net_effect"),
        break_even.alias("break_even_savings"),
    )


def _with_run(frame: Any, *, run_id: str, run_mode: str) -> Any:
    from pyspark.sql import functions as F

    return frame.withColumn("run_id", F.lit(run_id)).withColumn("run_mode", F.lit(run_mode))
