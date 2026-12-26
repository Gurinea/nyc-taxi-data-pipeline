WITH
(
    SELECT run_id FROM nyc_taxi.etl_runs
    WHERE run_mode = 'full' AND status = 'published'
    ORDER BY published_at DESC LIMIT 1
) AS latest_run
SELECT savings_per_avoided_trip, data_candidate_trips,
       capped_potential_trips, accepted_passengers, individual_passengers,
       avoided_rides, discount_cost, surcharge_revenue,
       operational_savings, net_effect, break_even_savings
FROM nyc_taxi.mart_business_case
WHERE run_id = latest_run
ORDER BY savings_per_avoided_trip;
