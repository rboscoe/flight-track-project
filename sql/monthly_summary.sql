-- Combine the underlying counts and minutes so busy days carry their proper weight.
SELECT COUNT(*) AS days_reported,
       SUM(scheduled_flights) AS scheduled,
       SUM(cancelled_flights) AS cancelled,
       ROUND(100.0 * SUM(cancelled_flights) / SUM(scheduled_flights), 2) AS cancelled_pct,
       ROUND(SUM(arrival_minutes_sum) / SUM(eligible_arrivals), 2) AS avg_arrival_minutes,
       MAX_BY(flight_date, scheduled_flights) AS busiest_day,
       MAX(scheduled_flights) AS peak_volume,
       MAX_BY(flight_date, avg_arrival_delay_minutes) AS worst_arrival_day,
       ROUND(MAX(avg_arrival_delay_minutes), 2) AS peak_avg_arrival_minutes
FROM workspace.flight_pipeline.gold_daily_flight_trends;
