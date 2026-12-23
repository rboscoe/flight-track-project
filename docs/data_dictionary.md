# Silver flight data

Each row represents a scheduled flight. Use `silver_flights` for January reporting and `silver_flights_sample` for testing. The sample overlaps the month, so never combine them.

| Column | Spark type | Meaning |
| --- | --- | --- |
| flight_date | date | Scheduled flight date |
| airline, flight_number | string | Reporting airline and flight identifier |
| origin, destination | string | Uppercase three-letter airport codes |
| scheduled_departure, actual_departure | string | Local departure times in HHMM |
| scheduled_arrival, actual_arrival | string | Local arrival times in HHMM |
| departure_delay_minutes, arrival_delay_minutes | double | Signed delay in minutes. Negative values mean early. |
| is_cancelled, is_diverted | boolean | BTS indicators converted from 0 or 1 |
| cancellation_code | string | Source reason code when provided |
| distance_miles | double | Positive flight distance in miles |
| _source_file | string | Original Unity Catalog volume path |
| flight_year, flight_month | integer | Calendar year and month |
| day_of_week | string | Weekday name derived from flight_date |
| route | string | Origin and destination joined by a hyphen |
| is_delayed | boolean | True for an eligible arrival delay of at least 15 minutes, false below 15, otherwise null when ineligible or unobserved |

## Cleaning rules

Each Bronze input comes from one file. Silver excludes the ingestion timestamp and uses Spark distinct across the remaining columns before selecting the analysis fields. This avoids merging flights that differ in a source field outside the selected 15.

Blank text becomes null. A missing actual time or delay does not invalidate a scheduled flight. The January CSV has 239 actual arrival times and 40 actual departure times recorded as 2400. These values and leading zeros are preserved.

Cancelled and diverted flights remain available for volume and cancellation metrics. All 21,901 missing arrival delays in this month came from these two groups. Use the 525,370 non-null delay flags as the denominator for arrival performance. A flight that arrived early is a subset of on-time flights.

Invalid January dates, malformed carrier or airport codes, nonnumeric flight identifiers, invalid status flags, nonpositive or nonfinite distances, missing scheduled times, malformed times and invalid nonblank delays go to `silver_rejected` or `silver_rejected_sample`. These tables keep the original fields except ingestion time and add the first failed rule as `rejection_reason`. Code format checks do not verify membership in an airport or carrier registry.

## Gold tables

Each table summarizes the same 547,271 flights. Choose one grouping for a report. Adding totals across tables counts flights repeatedly.

| Table | One row per | January rows |
| --- | --- | ---: |
| gold_airline_performance | Reporting airline | 15 |
| gold_airport_delays | Origin airport | 334 |
| gold_daily_flight_trends | Flight date | 31 |
| gold_cancellation_summary | Airline and flight date | 465 |

All tables include scheduled_flights, cancelled_flights and cancellation_pct (100 times cancellations divided by scheduled flights). The cancellation summary splits cancellations into code_a through code_d and other_or_missing.

The three performance tables also include these metrics.

- observed_departures counts non-cancelled flights with a recorded departure delay, including diverted flights. departure_minutes_sum divided by observed_departures gives avg_departure_delay_minutes.
- eligible_arrivals counts non-null Silver delay flags. arrival_minutes_sum divided by eligible_arrivals gives avg_arrival_delay_minutes. Both averages include early flights as negative minutes.
- delayed_arrivals counts eligible arrivals at least 15 minutes late. delayed_pct and on_time_pct use eligible arrivals as their denominator. An empty denominator yields null.
- Only gold_airport_delays includes departure_delay_rank. The 86 origins with at least 1,000 observed departures are ranked from highest to lowest average departure delay. This project threshold limits the influence of small groups. Ties share a rank and smaller origins retain a null rank. Arrival metrics here describe flights leaving each origin.

When combining groups, sum the numerators and denominators before dividing. For example, use total cancellations divided by total scheduled flights instead of averaging daily cancellation rates.
