WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT direction, zone_name, borough, trip_count, rank_overall
FROM nyc_taxi.mart_zone_demand
WHERE run_id = latest_run AND rank_overall <= 20
ORDER BY direction, rank_overall;
