# Flight Data Engineering Pipeline

This pipeline turns 547,271 U.S. domestic flight records from January 2024 into Delta Lake tables, SQL reports and charts. Each metric can be traced back to the original Bureau of Transportation Statistics CSV.

**Stack** · Python · SQL · Apache Spark (PySpark) · Delta Lake · Databricks Free Edition · Matplotlib

[Architecture](docs/architecture.md) · [Setup guide](docs/databricks_setup.md) · [Data dictionary](docs/data_dictionary.md) · [Quality checks](#quality-checks) · [Chart gallery](#chart-gallery)

In January 2024, 20,389 of 547,271 scheduled flights were cancelled (3.73%). January 15 had the highest daily cancellation rate at 15.91%. Of 525,370 eligible arrivals, 75.94% were on time under the 15-minute rule. Signed delays averaged 15.62 minutes at departure and 10.35 minutes at arrival.

![Daily mean departure and arrival delays both peaked on January 15. Arrival delays averaged 50.48 minutes that day.](docs/screenshots/05_delays.png)

[View the executed Databricks notebook screenshot](docs/screenshots/databricks_notebook.png)

## Prepare the data locally

1. Install Python 3.10 or newer. Sample preparation was tested with Python 3.14.6 and requires no packages.
2. Follow the [BTS download instructions](data/README.md) to place the ZIP in `data/raw/`. Skip this step if it is already present.
3. From the project root, run the following in PowerShell.

```powershell
python scripts/prepare_sample.py
(Import-Csv data/sample/flights_sample.csv).Count
git check-ignore data/raw/flights_2024_01.zip data/sample/flights_sample.csv
```

Expect 547,271 input records, 110 columns and 1,000 sample rows. PowerShell may assign a temporary name to the empty final header. In a Git checkout, the last command confirms both paths are ignored. Skip that command if using the source ZIP.

## Run in Databricks Free Edition

Import the notebooks as source files and use serverless compute. The [setup guide](docs/databricks_setup.md) shows how to create the volume and upload the two CSVs. Choose a dedicated schema because each refresh replaces its target tables.

| Order | Notebook | What to check |
| --- | --- | --- |
| 1 | [Bronze](notebooks/01_bronze_ingestion.py) | Run the setup cell first. Upload both CSVs, then run once with `dataset = "sample"` and once with `dataset = "full"`. |
| 2 | [Silver](notebooks/02_silver_cleaning.py) | Check the accepted, duplicate and rejected counts for both inputs. |
| 3 | [Gold](notebooks/03_gold_aggregation.py) | Verify the 15 carriers, 334 origins, 31 days and 465 carrier-date pairs. |
| 4 | [SQL analysis](notebooks/04_sql_analysis.sql) | Review the five result tables. |
| 5 | [Visualizations](notebooks/05_visualizations.py) | Inspect the five charts and download the PNG archive from the volume. |

## Quality checks

From the repository root, run the local tests and build the Databricks test notebook.

```powershell
python -m unittest discover -s tests -v
python scripts/build_quality_notebook.py
```

After Gold, import `build/06_data_quality.py` into Databricks and select **Run all**. The notebook reads the existing tables without overwriting them. The [test guide](docs/databricks_setup.md#run-the-quality-suite) explains the build step and expected results.

Nine [local tests](tests/test_data_quality.py) passed. In Databricks, the [quality suite](tests/databricks_quality.py) reproduced all 547,271 Silver rows and reconciled 845 Gold groups. The January data had no exact duplicates or rejected rows, so the suite tested those cases separately using temporary variations of a sample record.

## Workflow

The pipeline uses ETL (extract, transform, load) to turn CSV records into reporting tables. PySpark is the Python interface to Apache Spark. A DataFrame represents rows and named columns that Spark can process together.

| Stage | Output |
| --- | --- |
| Bronze | Preserve source values and record file information in a Delta Lake table |
| Silver | Standardize names and types, separate invalid rows, remove exact duplicates and retain cancellations |
| Gold | Summarize airline performance, airport delays, cancellations and daily trends |
| Analysis | Compare airline performance, airport delays and daily trends with [five SQL reports](#sql-findings) and five Matplotlib charts. |

Delta Lake supports transactional updates to individual tables. Each refresh rebuilds the selected tables to avoid appending the same month twice. The checks and chart annotations target January 2024. The notebooks were verified individually in Databricks Free Edition. A final uninterrupted run from a clean workspace was not performed.

## SQL findings

January 2 had the most scheduled flights (18,977), with an average arrival delay of 1.37 minutes. January 15 had slightly fewer flights (18,620), yet its average arrival delay reached 50.48 minutes. The reports describe the difference without establishing a cause.

| Report | January 2024 result |
| --- | --- |
| [Airline performance](sql/airline_performance.sql) | YX led 15 reporting carriers with 82.97% of eligible arrivals on time. |
| [Airport delays](sql/airport_delays.sql) | DSM had the highest average departure delay (32.01 minutes) among 86 origins with at least 1,000 observed departures. |
| [Cancellations](sql/cancellation_analysis.sql) | AS cancelled 3,119 of 17,775 flights (17.55%). Its daily rate reached at least 10% on 24 days. |
| [Daily trends](sql/daily_flight_trends.sql) | January 15 had 2,962 cancellations and a mean departure delay of 49.15 minutes. |
| [Monthly summary](sql/monthly_summary.sql) | The monthly arrival average of 10.35 minutes weights each eligible arrival equally. |

## Chart gallery

The two carrier charts use different denominators. YX led on-time performance at 82.97% of eligible arrivals. DL had the lowest cancellation rate at 0.64% of scheduled flights.

| On-time arrivals | Cancellations |
| --- | --- |
| [![On-time percentages for 15 carriers](docs/screenshots/01_on_time.png)](docs/screenshots/01_on_time.png) | [![Cancellation rates from AS at 17.55% to DL at 0.64%](docs/screenshots/03_cancellations.png)](docs/screenshots/03_cancellations.png) |

| Departure delays by origin | Daily scheduled volume |
| --- | --- |
| [![DSM leads the ten ranked origins at 32.01 minutes](docs/screenshots/02_airports.png)](docs/screenshots/02_airports.png) | [![Daily scheduled flights peaked at 18,977 on January 2](docs/screenshots/04_volume.png)](docs/screenshots/04_volume.png) |

## Project layout

- [data](data/README.md) documents the source, layout and sample.
- [scripts/prepare_sample.py](scripts/prepare_sample.py) validates the input shape and creates a repeatable local sample.
- [Databricks setup](docs/databricks_setup.md) covers notebook import, CSV upload and verification of all three layers.
- The [sql](sql/) directory contains standalone versions of the five notebook queries.
