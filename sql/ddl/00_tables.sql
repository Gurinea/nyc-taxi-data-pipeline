CREATE TABLE IF NOT EXISTS nyc_taxi.etl_runs
(
    run_id String,
    run_mode LowCardinality(String),
    status LowCardinality(String),
    source_file_count UInt16,
    raw_rows UInt64,
    valid_rows UInt64,
    rejected_rows UInt64,
    duplicate_rows UInt64,
    started_at DateTime64(3, 'UTC'),
    published_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (run_mode, published_at, run_id);

CREATE TABLE IF NOT EXISTS nyc_taxi.quality_metrics
(
    run_id String,
    metric_name LowCardinality(String),
    metric_value Float64,
    threshold Float64,
    status LowCardinality(String),
    measured_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (run_id, metric_name);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_zone_demand
(
    direction LowCardinality(String),
    zone_id UInt16,
    borough Nullable(String),
    zone_name Nullable(String),
    service_zone Nullable(String),
    trip_count UInt64,
    rank_overall UInt16,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, direction, rank_overall, zone_id);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_peak_hours
(
    day_type LowCardinality(String),
    pickup_hour UInt8,
    trip_count UInt64,
    avg_distance Float64,
    avg_total_amount Float64,
    rank_within_day_type UInt8,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, day_type, rank_within_day_type, pickup_hour);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_trip_distribution
(
    pickup_year UInt16,
    trip_length_type LowCardinality(String),
    day_type LowCardinality(String),
    airport_proxy Bool,
    trip_count UInt64,
    avg_distance Float64,
    avg_duration_minutes Float64,
    avg_total_amount Float64,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, pickup_year, trip_length_type, day_type, airport_proxy);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_peak_hours_by_trip_length
(
    trip_length_type LowCardinality(String),
    pickup_hour UInt8,
    trip_count UInt64,
    rank_within_type UInt8,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, trip_length_type, rank_within_type, pickup_hour);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_top_zones_by_trip_type
(
    trip_length_type LowCardinality(String),
    direction LowCardinality(String),
    zone_id UInt16,
    borough Nullable(String),
    zone_name Nullable(String),
    trip_count UInt64,
    rank_within_segment UInt8,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, trip_length_type, direction, rank_within_segment, zone_id);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_payment_by_trip_type
(
    trip_length_type LowCardinality(String),
    payment_type LowCardinality(String),
    trip_count UInt64,
    payment_share Float64,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, trip_length_type, payment_type);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_payment_trend
(
    pickup_year UInt16,
    payment_type LowCardinality(String),
    trip_count UInt64,
    payment_share Float64,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, pickup_year, payment_type);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_rideshare_candidates
(
    pickup_year UInt16,
    pickup_month UInt8,
    candidate_pairs UInt64,
    candidate_trips UInt64,
    source_trip_count UInt64,
    candidate_share Float64,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, pickup_year, pickup_month);

CREATE TABLE IF NOT EXISTS nyc_taxi.mart_business_case
(
    savings_per_avoided_trip Float64,
    total_trips Float64,
    data_candidate_trips Float64,
    capped_potential_trips Float64,
    accepted_passengers Float64,
    individual_passengers Float64,
    avoided_rides Float64,
    discount_cost Float64,
    surcharge_revenue Float64,
    operational_savings Float64,
    net_effect Float64,
    break_even_savings Float64,
    run_id String,
    run_mode LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, savings_per_avoided_trip);
