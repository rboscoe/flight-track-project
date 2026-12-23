-- Databricks notebook source
-- MAGIC %md
-- MAGIC # January 2024 | Flight performance
-- MAGIC Run Gold first. These read-only reports use the full month. A flight is late at 15 minutes or more.
-- MAGIC Cancellation rates use all scheduled flights. Arrival metrics use eligible arrivals only.
-- MAGIC The cancellation comparison includes carriers with at least 1,000 scheduled flights in January.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Which carriers had the highest share of on-time arrivals?

-- COMMAND ----------

-- Rank on unrounded rates. The denominator excludes cancellations and diversions.
SELECT airline, scheduled_flights, eligible_arrivals, delayed_arrivals,
       ROUND(on_time_pct, 2) AS on_time_pct,
       ROUND(avg_arrival_delay_minutes, 2) AS avg_arrival_minutes,
       ROUND(cancellation_pct, 2) AS cancelled_pct
FROM workspace.flight_pipeline.gold_airline_performance AS a
WHERE eligible_arrivals > 0
ORDER BY a.on_time_pct DESC, airline;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Which ten origins had the longest average departure delays?

-- COMMAND ----------

-- Gold ranks only origins with at least 1,000 observed departures.
SELECT departure_delay_rank, origin, observed_departures,
       ROUND(avg_departure_delay_minutes, 2) AS avg_departure_minutes
FROM workspace.flight_pipeline.gold_airport_delays
WHERE departure_delay_rank IS NOT NULL
ORDER BY departure_delay_rank, origin
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## How often did carriers cancel at least 10% of a day’s schedule?

-- COMMAND ----------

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

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## How did scheduled volume, delays and cancellations change each day?

-- COMMAND ----------

-- Keep all dates in calendar order, including days with zero cancellations.
SELECT flight_date, scheduled_flights, cancelled_flights,
       ROUND(cancellation_pct, 2) AS cancelled_pct,
       ROUND(avg_departure_delay_minutes, 2) AS avg_departure_minutes,
       ROUND(avg_arrival_delay_minutes, 2) AS avg_arrival_minutes
FROM workspace.flight_pipeline.gold_daily_flight_trends
ORDER BY flight_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## How did the month compare with its busiest and most delayed days?

-- COMMAND ----------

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
