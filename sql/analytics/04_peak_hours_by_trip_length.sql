WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT trip_length_type, rank_within_type, pickup_hour, trip_count
FROM nyc_taxi.mart_peak_hours_by_trip_length
WHERE run_id = latest_run
  AND trip_length_type IN ('short', 'long')
  AND rank_within_type <= 5
ORDER BY trip_length_type, rank_within_type;
