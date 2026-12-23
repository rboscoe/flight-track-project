# Flight pipeline architecture

This batch pipeline processes one month of BTS data. The source ZIP and the generated sample stay outside Git. Both CSVs go into the same Unity Catalog volume, with separate file paths and tables to keep sample records out of monthly totals.

```mermaid
flowchart TD
    BTS["BTS January 2024 ZIP"] --> Full["Full CSV · 547,271 flights"]
    BTS --> Sample["Seeded sample · 1,000 flights"]
    Full --> V["Unity Catalog volume · raw_flights"]
    Sample --> V
    V --> B["Bronze · source strings and ingestion metadata"]
    B --> S["Silver · validate, deduplicate and type fields"]
    S --> R["Rejected records and first failed rule"]
    S --> G["Gold · full month only"]
    G --> A["15 carriers"]
    G --> O["334 origins"]
    G --> D["31 dates"]
    G --> C["465 carrier-date pairs"]
    A & O & D & C --> SQL["Five SQL reports"]
    A & O & D --> Charts["Five Matplotlib charts"]
    B & S & G -.-> Checks["Read-only quality checks"]
```

## How the layers fit together

- **Bronze** checks the CSV header before assigning columns by position. Times such as 0856 retain leading zeros. The trailing unnamed CSV field becomes `_trailing_field`.
- **Silver** compares the full source record before selecting the reporting columns. It ignores ingestion time for duplicate detection. The sample and full month each have an accepted table and a rejection table.
- **Gold** uses only the full Silver table. Keeping counts and signed minute totals lets reports weight each flight equally when combining daily summaries.
- **Reporting** uses the same Gold tables for SQL and Python. Python collects only small summaries for plotting. The chart ZIP shares the volume with the inputs, but Bronze reads explicitly named CSV files.
- **Verification** reconstructs Silver in memory and compares every row with the saved results. It then recomputes grouped metrics from Silver and compares each key with Gold.

## Refresh and recovery

A Delta write replaces one table at a time. If a notebook stops after a write, check its error, correct the input or configuration, rerun that stage and refresh its downstream stages before using the reports. The notebooks are run manually. There is no scheduled job or cross-table transaction.

For another month, review the source layout, file names, date validation, expected counts, ranking thresholds and chart annotations. See [field definitions](data_dictionary.md) and [execution instructions](databricks_setup.md).
