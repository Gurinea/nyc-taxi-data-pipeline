WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT day_type, pickup_hour, trip_count, rank_within_day_type
FROM nyc_taxi.mart_peak_hours
WHERE run_id = latest_run AND rank_within_day_type <= 5
ORDER BY day_type, rank_within_day_type;
