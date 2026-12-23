# Run Bronze in Databricks Free Edition

## Verified results

On December 22, 2026, the imported notebook ran on Free Edition serverless compute with the workspace catalog. All four Python cells succeeded on each run.

| Input | Delta table in flight_pipeline | Runs | Rows after each write | Columns |
| --- | --- | ---: | ---: | ---: |
| Sample | bronze_flights_sample | 2 | 1,000 | 112 |
| January 2024 | bronze_flights | 1 | 547,271 | 112 |

The notebook checked input counts and compared each saved table's row count and ordered column names with its DataFrame. The sample rerun verified that rows did not accumulate. The final output showed the expected source file and an ingestion timestamp for each dataset. These checks do not establish field-by-field equality.

## Reproduce the runs

Use [Free Edition](https://www.databricks.com/learn/free-edition) and complete sign-in in your browser. No token, local Spark installation or GitHub connection is needed.

1. Sign in to Databricks Free Edition. Open Catalog and identify a writable catalog. Unity Catalog organizes tables and files by catalog and schema.
2. In Workspace, open a folder you own and choose Import from its menu. Import [01_bronze_ingestion.py](../notebooks/01_bronze_ingestion.py) as a notebook. Use serverless compute.
3. In the first Python cell, adjust `catalog` if necessary and keep `dataset = "sample"`. Run just that cell. It creates the project schema and a managed volume (a folder for files) if absent. Check that the printed destination is reserved for this project. The last cell replaces that table.
4. In Catalog, open your catalog → flight_pipeline → Volumes → raw_flights. Upload `data/sample/flights_sample.csv` directly into the volume root, retaining its name. The path should match the printed path.
5. Run all cells. The notebook checks the header, reads all fields as strings, displays five records and checks the count before writing. Spark may warn about the unnamed final field. The notebook checks it separately and names it `_trailing_field`. Blank CSV values may read as null. Keep the original files for exact source formatting.
6. Expect 1,000 rows and 112 columns in `bronze_flights_sample` (110 source positions plus source path and ingestion time). Run again. The count should stay at 1,000 while the ingestion time changes.
7. For the full run, extract the CSV from the [BTS ZIP](../data/README.md) as `data/raw/flights_2024_01.csv` if absent. Upload that CSV to the same volume root. Change `dataset` to `"full"` and run all cells. Expect 547,271 rows in `bronze_flights`.

To confirm the storage format, run this in a new SQL cell after the sample run. Substitute your catalog if needed. Check for `delta` in the format column.

```sql
DESCRIBE DETAIL workspace.flight_pipeline.bronze_flights_sample;
```

If setup fails, check catalog permissions to create schemas, volumes and tables. For a file error compare the uploaded name and location to the printed source path. For a header or count mismatch, check the selected file and month before retrying.

Free Edition restricts outbound networking and compute usage. See [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and the [official CSV and DataFrame tutorial](https://docs.databricks.com/aws/en/getting-started/dataframes).

## Run Silver after Bronze

1. Confirm both Bronze tables exist in the project schema. Import [02_silver_cleaning.py](../notebooks/02_silver_cleaning.py) into Workspace and select serverless compute.
2. Set `schema` to the same catalog and schema used for Bronze. Leave `datasets = ["sample", "full"]` to process both. For sample-only testing use `["sample"]`.
3. Select **Run all**. Each selected run replaces its Silver and rejection tables. The notebook compares the saved results with fixed January 2024 totals after writing. A failed check does not roll back the writes. Investigate failures before using these tables downstream.
4. Check the final output for PASS on each dataset. To inspect the results, open Catalog → workspace → flight_pipeline → Tables. Use [the data dictionary](data_dictionary.md) to interpret nulls.

### Databricks Free Edition results

Both runs passed on December 22, 2026. The saved metrics matched an independent Python scan of the two source CSVs.

| Check | Sample | Full month |
| --- | ---: | ---: |
| Bronze input | 1,000 | 547,271 |
| Exact duplicates removed | 0 | 0 |
| Rejected | 0 | 0 |
| Silver rows | 1,000 | 547,271 |
| Silver columns | 21 | 21 |
| Cancellations | 48 | 20,389 |
| Diversions | 4 | 1,512 |
| Missing arrival delays | 52 | 21,901 |
| Arrivals at least 15 minutes late | 246 | 126,410 |
| Arrivals before schedule | 536 | 306,999 |

Neither input exercised duplicate removal or rejection with a positive count. The checks are specific to these input files. Reprofile before changing the month or sample.

## Run Gold after Silver

1. Confirm the full `silver_flights` table exists. Import [03_gold_aggregation.py](../notebooks/03_gold_aggregation.py) into Workspace and choose serverless compute.
2. Set the project schema in the first Python cell. Use the default 1,000-departure threshold to reproduce the January ranking.
3. Select **Run all**. This replaces four project tables in sequence. If a check fails, resolve the issue and rerun before using the outputs. The writes are separate transactions.
4. Verify four PASS lines for the tables and three for the ranking checks. Repeat the run to check that the [group counts](data_dictionary.md#gold-tables) stay unchanged.

Both Free Edition runs passed all five Python cells on December 22, 2026. Each saved table had unique keys and reconciled to 547,271 scheduled flights and 20,389 cancellations. The performance tables also matched 526,882 departure observations (8,232,221 signed minutes), 525,370 eligible arrivals (5,438,787 signed minutes) and 126,410 delayed arrivals. The cancellation codes totaled 7,736 A, 12,085 B, 568 C and zero D or unclassified.

An independent Python scan of the January CSV confirmed the leading results. DSM averaged 32.01 minutes across 1,151 observed departures. YX had 82.97% on-time arrivals. On January 15, 2,962 of 18,620 flights were cancelled. Expected totals, rankings and group counts are specific to this snapshot.

## Run the SQL reports after Gold

1. Import [04_sql_analysis.sql](../notebooks/04_sql_analysis.sql) into your Databricks Workspace as a SQL notebook. Open it with serverless compute.
2. If you used another catalog or schema, replace the workspace.flight_pipeline prefix in the five queries. Each reads the full January Gold tables without changing them.
3. Select **Run all**. Check that the five tables return 15 airline rows, 10 airport rows, 15 cancellation rows, 31 dates and one monthly summary.
4. To reproduce one report separately, paste its [standalone SQL](../sql/) into a SQL cell and run it. Check the [January findings](../README.md#sql-findings).

### How to read the reports

The airline query sorts by the unrounded on-time rate. The airport query uses the ranks calculated in Gold. The cancellation query uses a common table expression (CTE), a named query result, to combine daily rows into one row per carrier before joining monthly performance. WHERE filters individual days, CASE counts days with at least 10% cancellations, and HAVING keeps carriers with at least 1,000 scheduled flights for the month. All 15 met that threshold.

The daily report keeps dates in calendar order. The monthly report divides total signed arrival minutes by eligible arrivals and uses MAX_BY to retrieve the dates associated with peak volume and average arrival delay.

### Verification

All five SQL cells succeeded on Databricks Free Edition serverless compute. Each standalone query matched its corresponding notebook cell. An independent Python scan of the January BTS CSV reproduced all five result sets. For each report, the row count and checksum matched after sorting the rows and formatting numeric values to two decimal places. The checks covered 72 output rows. They compare displayed values, not unrounded precision or row order.

## Render and export the five charts

1. Import [05_visualizations.py](../notebooks/05_visualizations.py) as a Python notebook. Use serverless compute and the same catalog as Gold. The tested environment already included Matplotlib.
2. Select **Run all**. The notebook reads the Gold carrier, airport and daily tables. Spark's `collect()` brings only the small summaries into Python for plotting. The raw and Silver records stay in Spark.
3. Check the first PASS message for 15 carriers, 10 ranked origins and 31 dates. Review the five inline charts. January 2 should have the most scheduled flights and January 15 should have the highest mean delays.
4. The final cell writes and reads back `january_2024_charts.zip` in the existing `raw_flights` volume. Running again replaces that archive. Bronze reads named CSV paths, so the ZIP is excluded from ingestion.
5. In Catalog, open the project schema → Volumes → raw_flights. Refresh, open the ZIP's file options and select **Download file**. Extract the five PNGs into `docs/screenshots/` to refresh the README. The [workspace screenshot](screenshots/databricks_notebook.png) was captured separately.

All eight Python cells passed in Databricks Free Edition after converting the decimal cancellation percentage to a float for comparison with 17.55. The archive passed a local integrity check. All five PNGs were visually checked. The peak annotations, axis ranges and expected values are specific to January 2024.

## Run the quality suite

1. Use Python from the repository root to run the standard-library tests. They use temporary files and need no real dataset or Spark installation.

   ```powershell
   python -m unittest discover -s tests -v
   python scripts/build_quality_notebook.py
   ```

2. The [builder](../scripts/build_quality_notebook.py) combines the [test template](../tests/databricks_quality.py) with the current Bronze header check and Silver transformation and deduplication rules. It compiles each cell and omits the table refresh steps. Rebuild after changing those rules. If a source cell is renamed or moved, update the extraction markers in the builder.
3. Confirm that both Bronze inputs, both Silver outputs, both rejection tables and all four Gold tables exist. Import the generated `build/06_data_quality.py` into Workspace. The generated file is ignored by Git. The template alone lacks the production functions.
4. Select serverless compute, change the schema in the first Python cell if needed, and select **Run all**. Look for six successful Python cells and the final message `PASS: all January quality checks completed`.
5. On failure, check the first failing cell. For a missing table, run its upstream notebook. For an unexpected count or key, verify the month, input filenames and latest refresh before adjusting any reference values. The January totals and group counts are fixed for this snapshot.

### What passed

| Check | Observed result |
| --- | --- |
| Local archive and CSV handling | Nine tests passed, including missing, ambiguous and corrupt ZIPs, malformed CSV, missing and duplicate fields, absent records, wrong month and a short row that left the previous output intact. |
| Local sample reproduction | Processing the genuine ZIP into a temporary directory produced a byte-identical sample. |
| Bronze input guards | Reordered header, missing field, changed type and empty input each raised the expected error. |
| Duplicate handling | Three temporary rows became two. Replaying a flight with a different ingestion time did not add a row. Changing the tail number preserved a distinct flight. |
| Invalid fields | All 13 isolated variants were rejected for the expected reason. They cover invalid dates, codes, flags, distances, times and delays. |
| Arrival classification | 14 minutes and an early arrival were on time, 15 minutes was late and a missing delay stayed null. The tests accepted 2400. |
| Silver replay | The sample and full month matched the stored 21-column tables across 1,000 and 547,271 rows respectively. Both rejection tables were empty. |
| Gold reconciliation | All 15 airline, 334 origin, 31 daily and 465 airline-date groups matched fresh aggregations from Silver. |

The Silver replay uses equal row counts and Spark's `exceptAll` to compare values including duplicate occurrences. The Gold checks use a full outer join so missing groups on either side are visible. Counts and signed sums must match exactly. Rate and average comparisons allow an absolute difference below 0.000001 for numeric precision. Airport ranking checks remain in the Gold notebook.

The controlled inputs exist only in temporary DataFrames. The suite verifies the saved January snapshot without refreshing the tables. A complete execution from the source ZIP through reporting is a separate verification step.
