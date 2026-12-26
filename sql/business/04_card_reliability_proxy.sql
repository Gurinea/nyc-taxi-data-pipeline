WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run,
normalized AS
(
    SELECT
        pickup_year,
        multiIf(
            payment_type IN ('credit_card', 'crd', 'cre', 'credit', 'card', '1'), 'credit_card',
            payment_type IN ('cash', 'csh', 'cas', '2'), 'cash',
            payment_type IN ('no_charge', 'noc', 'no', '3'), 'no_charge',
            payment_type IN ('dispute', 'dis', '4'), 'dispute',
            payment_type IN ('unknown', 'unk', 'na', '5'), 'unknown',
            payment_type IN ('voided_trip', 'voided trip', '6'), 'voided_trip',
            payment_type
        ) AS payment_type,
        trip_count
    FROM nyc_taxi.mart_payment_trend
    WHERE run_id = latest_run
),
aggregated AS
(
    SELECT pickup_year, payment_type, sum(trip_count) AS trip_count
    FROM normalized
    GROUP BY pickup_year, payment_type
),
totals AS
(
    SELECT pickup_year, sum(trip_count) AS total_trip_count
    FROM aggregated
    GROUP BY pickup_year
)
SELECT
    aggregated.pickup_year,
    aggregated.payment_type,
    aggregated.trip_count,
    round(aggregated.trip_count * 100.0 / totals.total_trip_count, 2)
        AS payment_share_percent
FROM aggregated
INNER JOIN totals USING (pickup_year)
WHERE payment_type IN ('credit_card', 'cash', 'dispute', 'voided_trip')
ORDER BY pickup_year, payment_type;
