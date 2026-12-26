WITH
(
    SELECT run_id
    FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC
    LIMIT 1
) AS latest_run
SELECT direction, rank_overall, zone_id, borough, zone_name, trip_count
FROM nyc_taxi.mart_zone_demand
WHERE run_id = latest_run AND rank_overall <= 10
ORDER BY direction, rank_overall;
