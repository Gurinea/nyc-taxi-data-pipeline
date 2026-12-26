WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT
    run_id,
    source_file_count,
    raw_rows,
    valid_rows,
    rejected_rows,
    duplicate_rows,
    round(if(raw_rows = 0, 0, (rejected_rows + duplicate_rows) / raw_rows * 100), 4)
        AS rejected_percent,
    published_at
FROM nyc_taxi.etl_runs
WHERE run_id = latest_run;

WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT metric_name, metric_value, threshold, status
FROM nyc_taxi.quality_metrics
WHERE run_id = latest_run
ORDER BY metric_name;
