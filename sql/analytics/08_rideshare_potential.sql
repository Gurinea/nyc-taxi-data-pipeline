WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT pickup_year, pickup_month, candidate_pairs, candidate_trips,
       source_trip_count, round(candidate_share * 100, 2) AS candidate_share_percent
FROM nyc_taxi.mart_rideshare_candidates
WHERE run_id = latest_run
ORDER BY pickup_year, pickup_month;

WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT savings_per_avoided_trip, capped_potential_trips, accepted_passengers,
       avoided_rides, discount_cost, surcharge_revenue,
       operational_savings, net_effect, break_even_savings
FROM nyc_taxi.mart_business_case
WHERE run_id = latest_run
ORDER BY savings_per_avoided_trip;
