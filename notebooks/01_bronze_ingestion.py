# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze | January 2024 flight records
# MAGIC Run setup first. Upload the CSV to the printed volume path before continuing.
# MAGIC Each run replaces only the selected project table. Keep the source CSV unchanged.

# COMMAND ----------

import csv

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

catalog = "workspace"  # Change if your writable catalog has a different name.
dataset = "sample"  # Choose "sample" or "full".

inputs = {
    "sample": ("flights_sample.csv", 1000, "bronze_flights_sample"),
    "full": ("flights_2024_01.csv", 547271, "bronze_flights"),
}
filename, expected_count, table_name = inputs[dataset]
schema_name = f"`{catalog}`.flight_pipeline"
source_path = f"/Volumes/{catalog}/flight_pipeline/raw_flights/{filename}"
target = f"{schema_name}.{table_name}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema_name}.raw_flights")
print("Upload the CSV to", source_path)
print("Destination table", target)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the header before mapping values by position
# MAGIC The BTS export ends with an unnamed field. Give it a valid Delta column name.
# MAGIC Strings retain leading zeros in times and flight numbers.

# COMMAND ----------

source_columns = """
Year Quarter Month DayofMonth DayOfWeek FlightDate Reporting_Airline
DOT_ID_Reporting_Airline IATA_CODE_Reporting_Airline Tail_Number
Flight_Number_Reporting_Airline OriginAirportID OriginAirportSeqID OriginCityMarketID
Origin OriginCityName OriginState OriginStateFips OriginStateName OriginWac
DestAirportID DestAirportSeqID DestCityMarketID Dest DestCityName DestState
DestStateFips DestStateName DestWac CRSDepTime DepTime DepDelay DepDelayMinutes DepDel15
DepartureDelayGroups DepTimeBlk TaxiOut WheelsOff WheelsOn TaxiIn CRSArrTime ArrTime
ArrDelay ArrDelayMinutes ArrDel15 ArrivalDelayGroups ArrTimeBlk Cancelled
CancellationCode Diverted CRSElapsedTime ActualElapsedTime AirTime Flights Distance
DistanceGroup CarrierDelay WeatherDelay NASDelay SecurityDelay LateAircraftDelay
FirstDepTime TotalAddGTime LongestAddGTime DivAirportLandings DivReachedDest
DivActualElapsedTime DivArrDelay DivDistance Div1Airport Div1AirportID Div1AirportSeqID
Div1WheelsOn Div1TotalGTime Div1LongestGTime Div1WheelsOff Div1TailNum Div2Airport
Div2AirportID Div2AirportSeqID Div2WheelsOn Div2TotalGTime Div2LongestGTime
Div2WheelsOff Div2TailNum Div3Airport Div3AirportID Div3AirportSeqID Div3WheelsOn
Div3TotalGTime Div3LongestGTime Div3WheelsOff Div3TailNum Div4Airport Div4AirportID
Div4AirportSeqID Div4WheelsOn Div4TotalGTime Div4LongestGTime Div4WheelsOff Div4TailNum
Div5Airport Div5AirportID Div5AirportSeqID Div5WheelsOn Div5TotalGTime Div5LongestGTime
Div5WheelsOff Div5TailNum
""".split()


def check_header(header):
    if header != source_columns + [""]:
        raise ValueError("Unexpected header. Use the complete January 2024 BTS CSV or project sample.")


with open(source_path, encoding="utf-8-sig", newline="") as source:
    check_header(next(csv.reader(source), []))

raw_schema = StructType([
    StructField(name, StringType(), True)
    for name in source_columns + ["_trailing_field"]
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect the raw DataFrame
# MAGIC A DataFrame describes a table of rows and columns. Spark reads the data when
# MAGIC an action such as count or a table write requests results.

# COMMAND ----------

flights = (
    spark.read.schema(raw_schema)
    .option("header", True)
    .option("mode", "FAILFAST")
    .option("escape", '"')
    .csv(source_path)
    .withColumn("_source_file", F.lit(source_path))
    .withColumn("_ingested_at", F.current_timestamp())
)
flights.printSchema()
flights.select("FlightDate", "Reporting_Airline", "Origin", "Dest", "CRSDepTime", "ArrDelay").show(5)
input_count = flights.count()
if input_count != expected_count:
    raise ValueError(f"Expected {expected_count:,} records, found {input_count:,}. Write stopped.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Refresh and verify the managed Delta table
# MAGIC Overwrite keeps repeat runs from accumulating rows. No records are filtered or deduplicated.

# COMMAND ----------

flights.write.format("delta").mode("overwrite").saveAsTable(target)
saved = spark.table(target)
saved_count = saved.count()
if saved_count != input_count or saved.columns != flights.columns:
    raise RuntimeError("Stored row count or column names differ from the input DataFrame.")
print(f"Verified {saved_count:,} rows and {len(saved.columns)} columns in {target}.")
saved.select("_source_file", "_ingested_at").show(1, truncate=False)
