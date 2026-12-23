-- Gold ranks only origins with at least 1,000 observed departures.
SELECT departure_delay_rank, origin, observed_departures,
       ROUND(avg_departure_delay_minutes, 2) AS avg_departure_minutes
FROM workspace.flight_pipeline.gold_airport_delays
WHERE departure_delay_rank IS NOT NULL
ORDER BY departure_delay_rank, origin
LIMIT 10;
