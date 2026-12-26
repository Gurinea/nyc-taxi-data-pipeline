WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT pickup_year, day_type, airport_proxy, trip_count,
       round(avg_total_amount, 2) AS avg_total_amount
FROM nyc_taxi.mart_trip_distribution
WHERE run_id = latest_run AND trip_length_type = 'short'
ORDER BY pickup_year, trip_count DESC;
