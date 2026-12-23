# Databricks notebook source
# MAGIC %md
# MAGIC # Gold | January 2024 flight performance
# MAGIC Use the full Silver table only. Each output summarizes the same month
# MAGIC at a different level. Run after Silver and read the checks at the end.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

schema = "workspace.flight_pipeline"
minimum_departures = 1000
silver = spark.table(f"{schema}.silver_flights")

# Null observations stay out of averages. Negative delays count as early flights.
flights = silver.select(
    "airline", "origin", "flight_date", "cancellation_code", "is_delayed",
    F.col("is_cancelled").cast("long").alias("cancelled"),
    F.when(~F.col("is_cancelled"), F.col("departure_delay_minutes")).alias("dep"),
    F.when(F.col("is_delayed").isNotNull(), F.col("arrival_delay_minutes")).alias("arr"),
)
# Reference totals from the complete January BTS CSV, in the order below.
reference = (547271, 20389, 526882, 8232221, 525370, 5438787, 126410)
totals = flights.agg(
    F.count("*"), F.sum("cancelled"), F.count("dep"), F.sum("dep"),
    F.count("arr"), F.sum("arr"), F.sum(F.col("is_delayed").cast("long")),
).first()
if tuple(totals) != reference:
    raise ValueError(f"Silver differs from the January source: {totals}")
print("Silver matches the January CSV:", tuple(totals))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Airline, daily and airport performance
# MAGIC groupBy produces one row per key. Store counts and sums so that a later
# MAGIC report can combine groups without averaging averages.

# COMMAND ----------

def performance(key):
    grouped = flights.groupBy(key).agg(
        F.count("*").alias("scheduled_flights"),
        F.sum("cancelled").alias("cancelled_flights"),
        F.count("dep").alias("observed_departures"),
        F.sum("dep").alias("departure_minutes_sum"),
        F.avg("dep").alias("avg_departure_delay_minutes"),
        F.count("arr").alias("eligible_arrivals"),
        F.sum("arr").alias("arrival_minutes_sum"),
        F.avg("arr").alias("avg_arrival_delay_minutes"),
        F.count(F.when(F.col("is_delayed"), 1)).alias("delayed_arrivals"),
    )
    return grouped.selectExpr(
        "*",
        "100.0 * cancelled_flights / scheduled_flights AS cancellation_pct",
        "100.0 * try_divide(delayed_arrivals, eligible_arrivals) AS delayed_pct",
        "100.0 * try_divide(eligible_arrivals - delayed_arrivals, eligible_arrivals) AS on_time_pct",
    )


airlines = performance("airline")
daily = performance("flight_date")
airports = performance("origin")

# A window ranks comparable origins together. Ties share a rank.
eligible = F.col("observed_departures") >= minimum_departures
ranking = Window.partitionBy(eligible).orderBy(F.desc("avg_departure_delay_minutes"))
airports = airports.withColumn(
    "departure_delay_rank", F.when(eligible, F.dense_rank().over(ranking))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cancellations by airline and date
# MAGIC Include every scheduled flight in the denominator, even on days with no cancellations.

# COMMAND ----------

cancellations = flights.groupBy("airline", "flight_date").agg(
    F.count("*").alias("scheduled_flights"),
    F.sum("cancelled").alias("cancelled_flights"),
    F.expr("count_if(cancelled = 1 AND cancellation_code = 'A')").alias("code_a"),
    F.expr("count_if(cancelled = 1 AND cancellation_code = 'B')").alias("code_b"),
    F.expr("count_if(cancelled = 1 AND cancellation_code = 'C')").alias("code_c"),
    F.expr("count_if(cancelled = 1 AND cancellation_code = 'D')").alias("code_d"),
).selectExpr(
    "*",
    "cancelled_flights - code_a - code_b - code_c - code_d AS other_or_missing",
    "100.0 * cancelled_flights / scheduled_flights AS cancellation_pct",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save and check each managed Delta table
# MAGIC Validate the saved rows against the CSV and Silver totals. The expected
# MAGIC group counts and reason counts below apply to this January snapshot.

# COMMAND ----------

def save_and_check(name, frame, keys, expected_groups):
    target = f"{schema}.gold_{name}"
    frame.write.format("delta").mode("overwrite").saveAsTable(target)
    saved = spark.table(target)
    metrics = ["scheduled_flights", "cancelled_flights"]
    if name == "cancellation_summary":
        metrics += ["code_a", "code_b", "code_c", "code_d", "other_or_missing"]
        expected = reference[:2] + (7736, 12085, 568, 0, 0)
    else:
        metrics += ["observed_departures", "departure_minutes_sum", "eligible_arrivals",
                    "arrival_minutes_sum", "delayed_arrivals"]
        expected = reference

    invalid = ~F.col("cancellation_pct").between(0, 100)
    if name != "cancellation_summary":
        invalid = invalid | (F.col("eligible_arrivals") > 0) & (
            F.col("on_time_pct").isNull() | ~F.col("on_time_pct").between(0, 100)
            | (F.abs(F.col("on_time_pct") + F.col("delayed_pct") - 100) > 0.000001)
        )
    result = saved.agg(
        F.count("*"), F.countDistinct(*keys), F.count(F.when(invalid, 1)),
        *[F.sum(field) for field in metrics],
    ).first()
    if tuple(result) != (expected_groups, expected_groups, 0) + expected:
        raise ValueError(f"Check failed for {target}: {result}")
    print(f"PASS {target}: {expected_groups} unique groups, totals and rates checked")
    return saved


saved_airlines = save_and_check("airline_performance", airlines, ["airline"], 15)
saved_daily = save_and_check("daily_flight_trends", daily, ["flight_date"], 31)
saved_airports = save_and_check("airport_delays", airports, ["origin"], 334)
saved_cancellations = save_and_check(
    "cancellation_summary", cancellations, ["airline", "flight_date"], 465
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cross-check rankings against the independent CSV scan
# MAGIC Round only for display so that close averages retain their order.

# COMMAND ----------

ranked = saved_airports.filter("departure_delay_rank IS NOT NULL")
top = ranked.orderBy("departure_delay_rank", "origin").first()
best = saved_airlines.orderBy(F.desc("on_time_pct")).first()
peak = saved_daily.orderBy(F.desc("cancellation_pct")).first()
if ranked.count() != 86 or top.origin != "DSM" or round(top.avg_departure_delay_minutes, 2) != 32.01:
    raise ValueError("Airport ranking differs from January source")
if best.airline != "YX" or round(best.on_time_pct, 2) != 82.97:
    raise ValueError("Airline result differs from January source")
if str(peak.flight_date) != "2024-01-15" or peak.cancelled_flights != 2962:
    raise ValueError("Peak cancellation day differs from January source")
print(f"PASS airport: {top.origin}, {top.avg_departure_delay_minutes:.2f} minutes, {top.observed_departures} departures")
print(f"PASS airline: {best.airline}, {best.on_time_pct:.2f}% on time")
print(f"PASS peak: {peak.flight_date}, {peak.cancelled_flights}/{peak.scheduled_flights} cancelled ({peak.cancellation_pct:.2f}%)")
