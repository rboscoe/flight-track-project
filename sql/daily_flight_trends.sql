-- Keep all dates in calendar order, including days with zero cancellations.
SELECT flight_date, scheduled_flights, cancelled_flights,
       ROUND(cancellation_pct, 2) AS cancelled_pct,
       ROUND(avg_departure_delay_minutes, 2) AS avg_departure_minutes,
       ROUND(avg_arrival_delay_minutes, 2) AS avg_arrival_minutes
FROM workspace.flight_pipeline.gold_daily_flight_trends
ORDER BY flight_date;
