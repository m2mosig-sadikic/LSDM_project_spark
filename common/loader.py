"""Load the trace tables as DataFrames, with column names taken from schema.csv."""
import csv
import re
from pathlib import Path

from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

DATA_DIR = Path(__file__).resolve().parents[1] / "data"

# Booleans are written as 0/1 in the files, so they are read as integers.
TYPES = {"INTEGER": LongType(), "FLOAT": DoubleType(), "BOOLEAN": LongType()}


def _column_name(content):
    """'CPU rate' -> 'cpu_rate'."""
    return re.sub(r"[^a-z0-9]+", "_", content.lower()).strip("_")


def get_schema(table):
    """Build the Spark schema of a table from data/schema.csv."""
    with open(DATA_DIR / "schema.csv", newline="") as f:
        rows = [r for r in csv.DictReader(f)
                if r["file pattern"].startswith(table + "/")]
    if not rows:
        raise ValueError(f"Unknown table: {table}")
    rows.sort(key=lambda r: int(r["field number"]))
    return StructType([
        StructField(_column_name(r["content"]),
                    TYPES.get(r["format"], StringType()), True)
        for r in rows
    ])


def load_table(spark, table):
    """Load all downloaded parts of a table, e.g. 'task_events'."""
    return spark.read.csv(str(DATA_DIR / table), schema=get_schema(table),
                          header=False, pathGlobFilter="*.csv.gz")


if __name__ == "__main__":
    # Quick check: python -m common.loader
    from common.spark_session import get_spark

    spark = get_spark("loader-check")
    for name in ("machine_events", "job_events", "task_events", "task_usage"):
        if not (DATA_DIR / name).is_dir():
            continue
        df = load_table(spark, name)
        print(f"{name}: {df.count()} rows")
        df.show(3)
    spark.stop()
