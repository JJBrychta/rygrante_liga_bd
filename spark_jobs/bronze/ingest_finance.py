"""Bronze ingestion for the Finance domain (`fx_rates`, `invoices`, `expenses`).

Follows the reference pattern of `ingest_clients.py`:
- Explicit raw schema, every column as a string (no silent lossy casting). Raw values such
  as `issued_at` in both `YYYY-MM-DD` and `DD.MM.YYYY` formats stay exactly as delivered.
- Standardized technical metadata (`_batch_date`, `_ingested_at`, `_source_file`).
- Idempotent Delta write: tables are partitioned by `_batch_date` and only the
  `batch_date` partition is replaced (`replaceWhere`).

Daily source files for one `batch_date`:
- `<landing_root>/fx_rates/date=<batch_date>/part-000.json`  (JSON array, weekdays only)
- `<landing_root>/invoices/date=<batch_date>/part-000.jsonl` (JSON Lines)
- `<landing_root>/expenses/date=<batch_date>/part-000.csv`   (CSV with header)

A missing file (no `fx_rates` on weekends) is skipped instead of failing.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

FX_RATES_RAW_SCHEMA = StructType(
    [
        StructField("rate_date", StringType(), nullable=True),
        StructField("currency_from", StringType(), nullable=True),
        StructField("currency_to", StringType(), nullable=True),
        StructField("rate", StringType(), nullable=True),
    ]
)

INVOICES_RAW_SCHEMA = StructType(
    [
        StructField("inv_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("project_id", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("issued_at", StringType(), nullable=True),
        StructField("paid_at", StringType(), nullable=True),
    ]
)

EXPENSES_RAW_SCHEMA = StructType(
    [
        StructField("exp_id", StringType(), nullable=True),
        StructField("department", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("expense_date", StringType(), nullable=True),
    ]
)


def _path_exists(spark: SparkSession, path: str) -> bool:
    """Check a file through Spark's file system, so it works for local paths and S3/MinIO."""
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)  # noqa: SLF001
    return jvm_path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(jvm_path)  # noqa: SLF001


def _write_bronze(raw_df: DataFrame, batch_date: str, target_path: str) -> DataFrame:
    """Add Bronze metadata and replace only this `batch_date` partition."""
    bronze_df = (
        raw_df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .save(target_path)
    )
    return bronze_df


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    """Ingest fx_rates, invoices and expenses for one `batch_date` into Bronze Delta."""
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    fx_reader = spark.read.option("multiLine", "true").schema(FX_RATES_RAW_SCHEMA)
    invoices_reader = spark.read.schema(INVOICES_RAW_SCHEMA)
    expenses_reader = spark.read.option("header", "true").schema(EXPENSES_RAW_SCHEMA)

    sources = [
        ("fx_rates", "part-000.json", fx_reader.json),
        ("invoices", "part-000.jsonl", invoices_reader.json),
        ("expenses", "part-000.csv", expenses_reader.csv),
    ]

    for table_name, file_name, read in sources:
        source_path = join_path(resolved_landing, table_name, f"date={batch_date}", file_name)
        if not _path_exists(spark, source_path):
            print(f"bronze/{table_name}: no file for batch_date={batch_date}, skipping.")
            continue

        target_path = join_path(resolved_lakehouse, "bronze", table_name)
        bronze_df = _write_bronze(read(source_path), batch_date, target_path)
        print(f"bronze/{table_name}: {bronze_df.count()} rows for batch_date={batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
