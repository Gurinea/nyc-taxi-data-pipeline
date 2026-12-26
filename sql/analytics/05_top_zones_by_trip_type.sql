WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT trip_length_type, direction, rank_within_segment,
       zone_id, borough, zone_name, trip_count
FROM nyc_taxi.mart_top_zones_by_trip_type
WHERE run_id = latest_run
ORDER BY trip_length_type, direction, rank_within_segment;
