# January 2024 flight records

Source is the U.S. Bureau of Transportation Statistics, [Reporting Carrier On-Time Performance (1987–present)](https://www.transtats.bts.gov/DL_SelectFields.aspx?QO_fu146_anzr=&gnoyr_VQ=FGJ).

## Reproduce the input

1. Download the [January 2024 pre-zipped file](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2024_1.zip). Alternatively, choose 2024, January and the pre-zipped file on the BTS page. Use all fields.
2. Create `data/raw/` if needed. Save the ZIP there as `flights_2024_01.zip`. Leave it compressed for the local script.
3. Run `python scripts/prepare_sample.py` from the repository root. This replaces `data/sample/flights_sample.csv`.

The inspected ZIP contained a CSV and a field guide named `readme.html`. Its SHA-256 was `FE089B45523F9D4AC0CCD0E176A543D274E914EE5AE5BD384DBAAFC7DC06EBFD`. Use `Get-FileHash data/raw/flights_2024_01.zip` to compare downloads. BTS revisions could change this value.

## Observed layout

The CSV contained 547,271 records with 109 named columns and an unnamed trailing field. Preserve that last position when reading the file. City names can contain commas, so use a CSV parser. Times such as 0856 need their leading zero. Negative delays indicate early flights.

| Source fields selected for later analysis | Meaning |
| --- | --- |
| FlightDate, Reporting_Airline, Flight_Number_Reporting_Airline | Date, reporting carrier and flight number |
| Origin, Dest, Distance | Airport codes and distance in miles |
| CRSDepTime, DepTime, DepDelay | Scheduled and actual departure times, delay in minutes |
| CRSArrTime, ArrTime, ArrDelay | Scheduled and actual arrival times, delay in minutes |
| Cancelled, CancellationCode, Diverted | Status indicators and cancellation reason |

## Local sample

The script checks required headers, row widths and the January date prefix. It draws 1,000 records with a fixed random seed (202401), retaining their original order and field values. CSV quoting may change. The sample covers 31 dates and 15 reporting carriers, including 48 cancelled flights. Use it for development. Use the full month for reporting.

Dataset-specific redistribution terms were not confirmed. Git ignores the archive and CSV files. Recreate the sample directly from BTS.
