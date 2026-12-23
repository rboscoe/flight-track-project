# Databricks notebook source
# MAGIC %md
# MAGIC # Silver | January 2024 flight records
# MAGIC Run Bronze for the sample and full month first. This notebook refreshes
# MAGIC the two Silver tables and their rejection tables in the project schema.

# COMMAND ----------

from pyspark.sql import functions as F

schema = "workspace.flight_pipeline"
datasets = ["sample", "full"]  # Use ["sample"] for a quick check.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean the 15 analysis fields
# MAGIC Blank strings become null. A safe cast returns null for a malformed value
# MAGIC instead of stopping the batch. Validation below separates those failures.
# MAGIC Keep times as HHMM strings so 0856 and the BTS midnight value 2400 survive.

# COMMAND ----------

def clean_text(name):
    value = F.trim(F.col(name))
    return F.when(value != "", value)


def number(name):
    return F.expr(f"try_cast(`{name}` AS DOUBLE)")


def prepare_flights(rows):
    # Mark invalid source records before discarding any original fields.
    date = F.expr("try_cast(FlightDate AS DATE)")
    carrier = F.upper(clean_text("Reporting_Airline"))
    flight = clean_text("Flight_Number_Reporting_Airline")
    origin = F.upper(clean_text("Origin"))
    destination = F.upper(clean_text("Dest"))
    cancelled = number("Cancelled")
    diverted = number("Diverted")
    distance = number("Distance")

    valid_time = r"^(([01][0-9]|2[0-3])[0-5][0-9]|2400)$"
    reason = (
        F.when(date.isNull() | (F.date_format(date, "yyyy-MM") != "2024-01"), "flight date")
        .when(carrier.isNull() | ~carrier.rlike("^[A-Z0-9]{2,3}$"), "airline")
        .when(flight.isNull() | ~flight.rlike("^[0-9]+$"), "flight number")
        .when(origin.isNull() | ~origin.rlike("^[A-Z]{3}$"), "origin")
        .when(destination.isNull() | ~destination.rlike("^[A-Z]{3}$"), "destination")
        .when(cancelled.isNull() | ~cancelled.isin(0, 1), "cancelled flag")
        .when(diverted.isNull() | ~diverted.isin(0, 1), "diverted flag")
        .when(distance.isNull() | (distance <= 0) | (distance >= float("inf")), "distance")
    )
    for name in ["CRSDepTime", "CRSArrTime", "DepTime", "ArrTime"]:
        time = clean_text(name)
        if name.startswith("CRS"):
            reason = reason.when(time.isNull(), name)
        reason = reason.when(~time.rlike(valid_time), name)

    for name in ["DepDelay", "ArrDelay"]:
        delay = number(name)
        invalid = delay.isNull() | (F.abs(delay) >= float("inf"))
        reason = reason.when(clean_text(name).isNotNull() & invalid, name)

    checked = rows.withColumn("rejection_reason", reason)
    rejected = checked.filter("rejection_reason IS NOT NULL")
    valid = checked.filter("rejection_reason IS NULL").select(
        date.alias("flight_date"),
        carrier.alias("airline"),
        flight.alias("flight_number"),
        origin.alias("origin"),
        destination.alias("destination"),
        clean_text("CRSDepTime").alias("scheduled_departure"),
        clean_text("DepTime").alias("actual_departure"),
        number("DepDelay").alias("departure_delay_minutes"),
        clean_text("CRSArrTime").alias("scheduled_arrival"),
        clean_text("ArrTime").alias("actual_arrival"),
        number("ArrDelay").alias("arrival_delay_minutes"),
        (cancelled == 1).alias("is_cancelled"),
        F.upper(clean_text("CancellationCode")).alias("cancellation_code"),
        (diverted == 1).alias("is_diverted"),
        distance.alias("distance_miles"),
        "_source_file",
    )
    eligible = ~F.col("is_cancelled") & ~F.col("is_diverted")
    silver = (
        valid.withColumn("flight_year", F.year("flight_date"))
        .withColumn("flight_month", F.month("flight_date"))
        .withColumn("day_of_week", F.date_format("flight_date", "EEEE"))
        .withColumn("route", F.concat_ws("-", "origin", "destination"))
        .withColumn("is_delayed", F.when(eligible, F.col("arrival_delay_minutes") >= 15))
    )
    return silver, rejected

# COMMAND ----------

# MAGIC %md
# MAGIC ## Refresh and verify
# MAGIC Compare all 110 source positions before selecting the analysis fields.
# MAGIC Each Bronze table has one source file. Ignore ingestion time when comparing rows.
# MAGIC The expected totals below come from a separate scan of the January CSVs.

# COMMAND ----------

# Rows, cancellations, diversions, missing arrival delays, late arrivals, early arrivals.
expected = {
    "sample": (1000, 48, 4, 52, 246, 536),
    "full": (547271, 20389, 1512, 21901, 126410, 306999),
}


def refresh_silver(dataset):
    suffix = "_sample" if dataset == "sample" else ""
    bronze = spark.table(f"{schema}.bronze_flights{suffix}")
    target = f"{schema}.silver_flights{suffix}"
    quarantine = f"{schema}.silver_rejected{suffix}"
    total = bronze.count()
    if total != expected[dataset][0]:
        raise ValueError(f"Unexpected Bronze count for {dataset}: {total}")

    # Distinct runs before projection so similar but different flights survive.
    unique = bronze.drop("_ingested_at").distinct()
    silver, rejected = prepare_flights(unique)
    rejected.write.format("delta").mode("overwrite").saveAsTable(quarantine)
    rejected_count = spark.table(quarantine).count()
    silver.write.format("delta").mode("overwrite").saveAsTable(target)

    saved = spark.table(target)
    metrics = saved.selectExpr(
        "count(*) AS rows_saved",
        "count_if(is_cancelled) AS cancellations",
        "count_if(is_diverted) AS diversions",
        "count_if(arrival_delay_minutes IS NULL) AS missing_arrivals",
        "count_if(is_delayed) AS late",
        "count_if(arrival_delay_minutes < 0) AS early",
    ).first()
    duplicates = total - unique.count()
    print(f"{dataset}: input={total}, duplicates={duplicates}, rejected={rejected_count}")
    print(metrics)
    if metrics.rows_saved + rejected_count + duplicates != total:
        raise ValueError("Bronze and Silver counts do not reconcile.")
    if tuple(metrics) != expected[dataset]:
        raise ValueError("Saved totals differ from the January CSV profile.")

    invalid = saved.filter("""
        flight_date IS NULL OR distance_miles <= 0 OR route <> concat(origin, '-', destination)
        OR NOT (is_delayed <=> CASE WHEN NOT is_cancelled AND NOT is_diverted
                                    THEN arrival_delay_minutes >= 15 END)
    """)
    if invalid.limit(1).count():
        raise ValueError("Invalid derived values in Silver.")
    print(f"PASS {target}: {metrics.rows_saved:,} rows, {len(saved.columns)} columns")


for dataset in datasets:
    refresh_silver(dataset)
