"""Validate the January 2024 BTS archive and sample rows in source order."""

import csv
import random
from io import TextIOWrapper
from pathlib import Path
from zipfile import BadZipFile, ZipFile

DATA = Path(__file__).resolve().parents[1] / "data"
ARCHIVE = DATA / "raw" / "flights_2024_01.zip"
OUTPUT = DATA / "sample" / "flights_sample.csv"
FIELDS = (
    "FlightDate Reporting_Airline Flight_Number_Reporting_Airline Origin Dest "
    "CRSDepTime DepTime DepDelay CRSArrTime ArrTime ArrDelay Cancelled "
    "CancellationCode Diverted Distance"
).split()


def main():
    if not ARCHIVE.is_file():
        raise SystemExit(f"Download {ARCHIVE.name} first. See data/README.md.")
    try:
        prepare_sample()
    except BadZipFile as error:
        raise ValueError("Invalid BTS ZIP. Download the January archive again.") from error
    except (csv.Error, UnicodeDecodeError) as error:
        raise ValueError("Cannot read the BTS CSV. Check quoting and UTF-8 encoding.") from error


def prepare_sample():
    with ZipFile(ARCHIVE) as archive:
        files = [name for name in archive.namelist() if name.lower().endswith(".csv")]
        if len(files) != 1:
            raise ValueError("Expected one CSV in the BTS ZIP.")

        # Keep only 1,000 rows in memory while scanning the full month.
        rng = random.Random(202401)
        sample = []
        count = 0
        with archive.open(files[0]) as source:
            rows = csv.reader(TextIOWrapper(source, encoding="utf-8-sig", newline=""), strict=True)
            header = next(rows, [])
            if len(header) != len(set(header)):
                raise ValueError("Duplicate column names in the BTS CSV.")
            missing = set(FIELDS) - set(header)
            if missing:
                raise ValueError(f"Missing columns: {sorted(missing)}")
            date_index = header.index("FlightDate")
            for count, row in enumerate(rows, start=1):
                if len(row) != len(header):
                    raise ValueError(f"Unexpected column count at record {count}")
                if not row[date_index].startswith("2024-01-"):
                    raise ValueError(f"Expected January 2024 at record {count}")
                # Reservoir sampling gives every record the same chance of selection.
                if count <= 1000:
                    sample.append((count, row))
                else:
                    slot = rng.randrange(count)
                    if slot < 1000:
                        sample[slot] = (count, row)

    if count < 1000:
        raise ValueError("Expected at least 1,000 flights.")
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(header)
        writer.writerows(row for _, row in sorted(sample))
    print(f"Checked {count:,} records, {len(header)} columns. Wrote {len(sample):,} to {OUTPUT}")


if __name__ == "__main__":
    main()
