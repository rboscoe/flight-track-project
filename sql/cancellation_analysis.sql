-- Aggregate daily records to one row per airline before joining monthly performance.
WITH carrier_month AS (
    SELECT airline,
           SUM(scheduled_flights) AS scheduled,
           SUM(cancelled_flights) AS cancelled,
           SUM(CASE WHEN cancelled_flights * 10 >= scheduled_flights
                    THEN 1 ELSE 0 END) AS days_at_least_10_pct
    FROM workspace.flight_pipeline.gold_cancellation_summary
    WHERE scheduled_flights > 0
    GROUP BY airline
    HAVING SUM(scheduled_flights) >= 1000
)
SELECT m.airline, m.scheduled, m.cancelled,
       ROUND(100.0 * m.cancelled / m.scheduled, 2) AS cancelled_pct,
       m.days_at_least_10_pct,
       ROUND(a.on_time_pct, 2) AS on_time_pct
FROM carrier_month AS m
JOIN workspace.flight_pipeline.gold_airline_performance AS a
  ON m.airline = a.airline
ORDER BY m.cancelled / m.scheduled DESC, m.airline;
