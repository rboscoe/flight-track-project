# Databricks notebook source
# MAGIC %md
# MAGIC # January 2024 | Pipeline quality checks
# MAGIC Build locally with scripts/build_quality_notebook.py before importing.
# MAGIC These checks read Delta tables and use temporary DataFrames. No rows are saved.

# COMMAND ----------

from pyspark.sql import functions as F

schema = "workspace.flight_pipeline"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def table(name):
    full_name = f"{schema}.{name}"
    if not spark.catalog.tableExists(full_name):
        raise ValueError(f"Missing {full_name}. Run the corresponding pipeline notebook first.")
    return spark.table(full_name)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Rules copied from Bronze and Silver by the local build script

# COMMAND ----------

# INSERT_PRODUCTION_RULES

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema and input checks
# MAGIC Check column order before using positional comparisons. Stop early on a missing or empty input.

# COMMAND ----------

silver_types = {
    "flight_date": "date", "airline": "string", "flight_number": "string",
    "origin": "string", "destination": "string", "scheduled_departure": "string",
    "actual_departure": "string", "departure_delay_minutes": "double",
    "scheduled_arrival": "string", "actual_arrival": "string",
    "arrival_delay_minutes": "double", "is_cancelled": "boolean",
    "cancellation_code": "string", "is_diverted": "boolean", "distance_miles": "double",
    "_source_file": "string", "flight_year": "int", "flight_month": "int",
    "day_of_week": "string", "route": "string", "is_delayed": "boolean",
}


def validate_input(raw):
    check(raw.columns == source_columns + ["_trailing_field", "_source_file", "_ingested_at"],
          "Unexpected Bronze columns or order")
    check(all(t == "string" for _, t in raw.dtypes[:-1]) and raw.dtypes[-1][1] == "timestamp",
          "Unexpected Bronze types")
    check(not raw.isEmpty(), "Empty Bronze input")


def expect_failure(action, message):
    try:
        action()
    except (ValueError, AssertionError) as error:
        check(message in str(error), f"Unexpected failure: {error}")
    else:
        raise AssertionError(f"Expected failure: {message}")


sample = table("bronze_flights_sample")
validate_input(sample)
check_header(source_columns + [""])
expect_failure(lambda: check_header(source_columns[::-1] + [""]), "Unexpected header")
expect_failure(lambda: validate_input(sample.drop("Origin")), "Unexpected Bronze columns")
expect_failure(lambda: validate_input(sample.withColumn("Year", F.col("Year").cast("int"))),
               "Unexpected Bronze types")
expect_failure(lambda: validate_input(sample.limit(0)), "Empty Bronze input")
print("PASS input guards: reordered header, missing column, wrong type, empty input")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Controlled tests on one real sample record
# MAGIC Replay a record with a different ingestion time. For invalid cases change one field
# MAGIC per copy. These inputs exist only for the tests and never enter the reports.

# COMMAND ----------

base = sample.filter("Cancelled = '0.00' AND Diverted = '0.00'").orderBy(
    "FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin"
).limit(1)
replayed = base.withColumn("_ingested_at", F.current_timestamp())
# A change outside the reporting fields must survive deduplication.
changed = base.withColumn("Tail_Number", F.lit("TEST_ONLY"))
batch = base.unionByName(replayed).unionByName(changed)
check(distinct_rows(batch).count() == 2, "Expected just the replay to be removed")

cases = [
    ("FlightDate", "2024-01-99", "flight date"),
    ("Reporting_Airline", " ", "airline"),
    ("Flight_Number_Reporting_Airline", "X", "flight number"),
    ("Origin", None, "origin"), ("Dest", "12", "destination"),
    ("Cancelled", "2", "cancelled flag"), ("Diverted", None, "diverted flag"),
    ("Distance", "-1", "distance"), ("Distance", "NaN", "distance"),
    ("CRSDepTime", None, "CRSDepTime"), ("ArrTime", "2460", "ArrTime"),
    ("DepDelay", "bad", "DepDelay"), ("ArrDelay", "Infinity", "ArrDelay"),
]
# Cross join pairs the same source row with each test case.
variants = base.crossJoin(spark.createDataFrame(cases, ["field", "replacement", "expected"]))
for field in sorted({case[0] for case in cases}):
    variants = variants.withColumn(field, F.when(F.col("field") == field, F.col("replacement"))
                                   .otherwise(F.col(field)))
accepted, rejected = prepare_flights(variants)
check(accepted.isEmpty(), "An invalid variant was accepted")
check(rejected.count() == len(cases), "A rejection was lost")
check(rejected.filter("rejection_reason <> expected").isEmpty(), "Wrong rejection reason")

boundaries = base.crossJoin(spark.createDataFrame(
    [("14",), ("15",), ("-5",), (None,)], ["test_delay"]
)).withColumn("ArrDelay", F.col("test_delay")).withColumn("ArrTime", F.lit("2400"))
clean, errors = prepare_flights(boundaries)
flags = {r.arrival_delay_minutes: r.is_delayed for r in clean.collect()}
check(flags == {14: False, 15: True, -5: False, None: None}, "Delay boundary failed")
check(errors.isEmpty(), "Midnight or missing delay was rejected")
print(f"PASS replay, distinct flight, {len(cases)} rejection cases and four delay cases")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read-only rerun
# MAGIC Recompute Silver from Bronze. exceptAll compares rows including their multiplicity.
# MAGIC Equal counts and an empty difference prove the two results contain the same rows.

# COMMAND ----------

def verify_silver(suffix, expected):
    raw = table("bronze_flights" + suffix)
    saved = table("silver_flights" + suffix)
    quarantine = table("silver_rejected" + suffix)
    validate_input(raw)
    check(saved.dtypes == list(silver_types.items()), f"Silver schema mismatch {suffix}")
    check(raw.count() == expected[0], f"Bronze count mismatch {suffix}")
    check(raw.filter("_source_file IS NULL OR _ingested_at IS NULL").isEmpty(), "Missing lineage")
    rebuilt, rejects = prepare_flights(distinct_rows(raw))
    check(rejects.isEmpty() and quarantine.isEmpty(), f"Unexpected January rejects {suffix}")
    check(rebuilt.count() == expected[0], f"Unexpected duplicates or lost rows {suffix}")
    counts = saved.selectExpr(
        "count(*)", "count_if(is_cancelled)", "count_if(is_diverted)",
        "count_if(is_delayed)", "count_if(is_delayed IS NULL)",
        "count_if((is_cancelled OR is_diverted) AND is_delayed IS NOT NULL)",
        "count_if(arrival_delay_minutes < 0)",
    ).first()
    check(tuple(counts) == expected, f"Silver totals differ: {counts}")
    check(rebuilt.exceptAll(saved).isEmpty(), f"Silver replay differs {suffix}")
    print(f"PASS Silver{suffix}: {expected[0]:,} rows, schema, status counts and replay")


verify_silver("_sample", (1000, 48, 4, 246, 52, 0, 536))
verify_silver("", (547271, 20389, 1512, 126410, 21901, 0, 306999))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconcile each Gold group against Silver
# MAGIC A full outer join exposes missing and extra keys. Compare unrounded rates with
# MAGIC a small tolerance because SQL decimal and floating-point arithmetic differ.

# COMMAND ----------

silver = table("silver_flights")


def verify_gold(name, keys, groups):
    saved = table("gold_" + name)
    check(saved.count() == groups == saved.select(*keys).distinct().count(),
          f"Missing or repeated groups: {name}")
    metrics = [
        F.count("*").alias("n"),
        F.count_if("is_cancelled").alias("c"),
    ]
    checks = [
        "scheduled_flights = n", "cancelled_flights = c",
        "abs(cancellation_pct - 100D * c / n) < 0.000001",
        "cancellation_pct BETWEEN 0 AND 100",
    ]
    if name == "cancellation_summary":
        for code in "ABCD":
            metrics.append(F.count_if(F.col("is_cancelled") & (F.col("cancellation_code") == code))
                           .alias("reason_" + code))
            checks.append(f"code_{code.lower()} = reason_{code}")
        checks.append("code_a + code_b + code_c + code_d + other_or_missing = c")
    else:
        dep = F.when(~F.col("is_cancelled"), F.col("departure_delay_minutes"))
        arr = F.when(~F.col("is_cancelled") & ~F.col("is_diverted"), F.col("arrival_delay_minutes"))
        metrics += [
            F.count(dep).alias("nd"), F.count(arr).alias("na"),
            F.sum(dep).alias("sd"), F.sum(arr).alias("sa"),
            F.count_if(arr >= 15).alias("late"),
        ]
        checks += [
            "observed_departures = nd", "eligible_arrivals = na", "delayed_arrivals = late",
            "departure_minutes_sum = sd", "arrival_minutes_sum = sa",
            "abs(avg_departure_delay_minutes - sd / nd) < 0.000001",
            "abs(avg_arrival_delay_minutes - sa / na) < 0.000001",
            "abs(delayed_pct - 100D * late / na) < 0.000001",
            "abs(on_time_pct - 100D * (na - late) / na) < 0.000001",
        ]
    actual = silver.groupBy(*keys).agg(*metrics)
    joined = saved.join(actual, keys, "full")
    # A null comparison also fails, including a key present on only one side.
    valid = F.expr(" AND ".join(f"({condition})" for condition in checks))
    mismatch = joined.filter(~F.coalesce(valid, F.lit(False))).first()
    check(mismatch is None, f"{name} mismatch: {mismatch}")
    print(f"PASS {name}: {groups} groups match Silver")


verify_gold("airline_performance", ["airline"], 15)
verify_gold("airport_delays", ["origin"], 334)
verify_gold("daily_flight_trends", ["flight_date"], 31)
verify_gold("cancellation_summary", ["airline", "flight_date"], 465)
print("PASS: all January quality checks completed")
