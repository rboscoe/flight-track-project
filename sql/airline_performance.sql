-- Rank on unrounded rates. The denominator excludes cancellations and diversions.
SELECT airline, scheduled_flights, eligible_arrivals, delayed_arrivals,
       ROUND(on_time_pct, 2) AS on_time_pct,
       ROUND(avg_arrival_delay_minutes, 2) AS avg_arrival_minutes,
       ROUND(cancellation_pct, 2) AS cancelled_pct
FROM workspace.flight_pipeline.gold_airline_performance AS a
WHERE eligible_arrivals > 0
ORDER BY a.on_time_pct DESC, airline;
