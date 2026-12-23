"""Bundle the production rules and checks for a single read-only Databricks import."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BREAK = "# COMMAND ----------"


def notebook(name):
    return (ROOT / "notebooks" / name).read_text(encoding="utf-8")


def build():
    bronze = notebook("01_bronze_ingestion.py")
    silver = notebook("02_silver_cleaning.py")
    # Include only the header and transformation code. Never run a table refresh.
    header = bronze[bronze.index("source_columns ="):bronze.index("with open(source_path")]
    rules = silver[silver.index("def clean_text"):silver.index(BREAK, silver.index("def clean_text"))]
    distinct = next(line.strip() for line in silver.splitlines() if line.strip().startswith("unique ="))
    checks = (ROOT / "tests/databricks_quality.py").read_text(encoding="utf-8")
    helpers = header + rules + "\ndef distinct_rows(bronze):\n    " + distinct + "\n    return unique"
    source = checks.replace("# INSERT_PRODUCTION_RULES", helpers)
    if helpers not in source or ".write." in source or "saveAsTable" in source:
        raise ValueError("Check the notebook layout and remove any table writes.")
    for cell in source.split(BREAK):
        compile(cell, "quality notebook", "exec")
    output = ROOT / "build/06_data_quality.py"
    output.parent.mkdir(exist_ok=True)
    output.write_text(source, encoding="utf-8")
    print(f"Import {output} into Databricks.")


if __name__ == "__main__":
    build()
