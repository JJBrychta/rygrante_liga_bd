"""Silver transformation & quarantine for `silver_invoices` and `silver_expenses`.

Follows the reference pattern of `transform_clients.py` (quarantine with `dq_reasons`,
deterministic dedup window, DQ audit + gate). Both tables are daily facts: every run
reads one `_batch_date` partition from Bronze and replaces the same partition in Silver
and in quarantine (`replaceWhere`), so re-runs and backfills are idempotent.

`silver_invoices`:
- `issued_at` / `paid_at` arrive as ISO `YYYY-MM-DD` or European `DD.MM.YYYY` strings and
  are parsed into `issued_date` / `paid_date` (format picked by regex, never guessed).
- Invoices whose `project_id` is not in `silver_projects` (`left_anti`) are quarantined.
- Negative amounts are valid credit notes (`is_credit_note`); unpaid invoices
  (`paid_date IS NULL`) are valid.
- `amount_eur` uses the `silver_fx_rates_daily` rate on `issued_date` (EUR = 1.0).
  `net_amount_eur` is the signed EUR amount, so credit notes reduce net revenue.

`silver_expenses`:
- Deduplicated by `exp_id`. Tie-breaker: newest `_ingested_at`, then the LOWEST `amount`.
  In the course data every near-duplicate is an inflated copy (+0.2-9%) of the original,
  and the lowest amount is always the original (also the most frequent value).
- `amount_eur` uses the rate on `expense_date`.

DQ: hard (ERROR) - zero NULL EUR amounts, unique keys; soft (WARN) - quarantine ratio
above 8%, duplicate rate above 10%. The gate runs BEFORE writing, so a failing batch
never lands in Silver.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_duplicate_rate,
    check_quarantine_ratio,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

VALID_CURRENCIES = ("EUR", "USD", "CZK")
VALID_EXPENSE_CATEGORIES = (
    "Cloud Infrastructure",
    "Software Licenses",
    "Travel & Lodging",
    "Training",
    "Hardware",
    "Office & Events",
    "Subcontractors",
)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _parse_date(column_name: str) -> Column:
    """Parse `YYYY-MM-DD` or `DD.MM.YYYY` into a DATE; anything else becomes NULL."""
    raw = F.trim(F.col(column_name))
    return (
        F.when(raw.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(raw, "yyyy-MM-dd"))
        .when(raw.rlike(r"^\d{2}\.\d{2}\.\d{4}$"), F.to_date(raw, "dd.MM.yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )


def _invalid_currency() -> Column:
    # `isin` returns NULL for a NULL value, so NULL must be checked explicitly.
    return F.col("currency").isNull() | ~F.col("currency").isin(*VALID_CURRENCIES)


def _with_reasons(df: DataFrame, *reasons: Column) -> DataFrame:
    return df.withColumn(
        "dq_reasons", F.filter(F.array(*reasons), lambda reason: reason.isNotNull())
    )


def _read_bronze_day(spark: SparkSession, path: str, batch_date: str) -> DataFrame:
    return (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )


def _to_eur(df: DataFrame, fx_to_eur: DataFrame, date_column: str) -> DataFrame:
    """Add `fx_rate` and `amount_eur` using the daily rate valid on `date_column`."""
    rates = fx_to_eur.withColumnRenamed("rate_date", date_column)
    return (
        df.join(rates, [date_column, "currency"], "left")
        .withColumn(
            "fx_rate",
            F.when(F.col("currency") == "EUR", F.lit(1.0)).otherwise(F.col("fx_rate")),
        )
        .withColumn("amount_eur", F.round(F.col("amount") * F.col("fx_rate"), 2))
    )


def _keep_first(df: DataFrame, key: str, *order: Column) -> DataFrame:
    window = Window.partitionBy(key).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")


def transform_invoices(
    bronze_df: DataFrame, projects_df: DataFrame, fx_to_eur: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Return (valid silver_invoices rows, quarantined rows) for one batch."""
    typed_df = (
        bronze_df.withColumn("inv_id", _clean_str("inv_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("project_id", _clean_str("project_id"))
        .withColumn("amount_raw", F.col("amount"))
        .withColumn("amount", F.trim("amount").cast("double"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("issued_date", _parse_date("issued_at"))
        .withColumn("paid_date", _parse_date("paid_at"))
    )

    # Referential integrity: project_ids that do not exist in silver_projects.
    orphan_ids = (
        typed_df.select("project_id")
        .where(F.col("project_id").isNotNull())
        .distinct()
        .join(projects_df.select("project_id"), "project_id", "left_anti")
        .withColumn("_is_orphan", F.lit(True))
    )
    typed_df = typed_df.join(orphan_ids, "project_id", "left")

    evaluated_df = _with_reasons(
        typed_df,
        F.when(F.col("inv_id").isNull(), F.lit("missing_inv_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("_is_orphan"), F.lit("orphan_project_id")),
        F.when(F.col("amount").isNull(), F.lit("invalid_amount")),
        F.when(_invalid_currency(), F.lit("invalid_currency")),
        F.when(F.col("issued_date").isNull(), F.lit("invalid_issued_at")),
        F.when(
            F.col("paid_at").isNotNull() & F.col("paid_date").isNull(), F.lit("invalid_paid_at")
        ),
        F.when(F.col("paid_date") < F.col("issued_date"), F.lit("paid_before_issued")),
    ).drop("_is_orphan")

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)
    valid_df = _keep_first(
        evaluated_df.filter(F.size("dq_reasons") == 0),
        "inv_id",
        F.col("_ingested_at").desc(),
        F.col("amount").asc(),
    )
    silver_df = (
        _to_eur(valid_df, fx_to_eur, "issued_date")
        .withColumn("is_credit_note", F.col("amount") < 0)
        .withColumn("is_paid", F.col("paid_date").isNotNull())
        .withColumn("net_amount_eur", F.col("amount_eur"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "inv_id",
            "client_id",
            "project_id",
            "amount",
            "currency",
            "issued_date",
            "paid_date",
            "is_paid",
            "is_credit_note",
            "fx_rate",
            "amount_eur",
            "net_amount_eur",
            "_batch_date",
            "_ingested_at",
            "_source_file",
            "_silver_updated_at",
        )
    )
    return silver_df, quarantine_df


def transform_expenses(
    bronze_df: DataFrame, fx_to_eur: DataFrame
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Return (deduplicated silver_expenses rows, quarantined rows, valid rows before dedup)."""
    typed_df = (
        bronze_df.withColumn("exp_id", _clean_str("exp_id"))
        .withColumn("department", _clean_str("department"))
        .withColumn("category", _clean_str("category"))
        .withColumn("amount_raw", F.col("amount"))
        .withColumn("amount", F.trim("amount").cast("double"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("expense_date", _parse_date("expense_date"))
    )
    evaluated_df = _with_reasons(
        typed_df,
        F.when(F.col("exp_id").isNull(), F.lit("missing_exp_id")),
        F.when(F.col("department").isNull(), F.lit("missing_department")),
        F.when(
            F.col("category").isNull() | ~F.col("category").isin(*VALID_EXPENSE_CATEGORIES),
            F.lit("invalid_category"),
        ),
        F.when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("invalid_amount")),
        F.when(_invalid_currency(), F.lit("invalid_currency")),
        F.when(F.col("expense_date").isNull(), F.lit("invalid_expense_date")),
    )

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)
    valid_df = evaluated_df.filter(F.size("dq_reasons") == 0)
    deduplicated_df = _keep_first(
        valid_df,
        "exp_id",
        F.col("_ingested_at").desc(),
        F.col("amount").asc(),  # near-duplicates are inflated copies: keep the original
        F.col("department").asc(),
        F.col("category").asc(),
    )
    silver_df = (
        _to_eur(deduplicated_df, fx_to_eur, "expense_date")
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "exp_id",
            "department",
            "category",
            "amount",
            "currency",
            "expense_date",
            "fx_rate",
            "amount_eur",
            "_batch_date",
            "_ingested_at",
            "_source_file",
            "_silver_updated_at",
        )
    )
    return silver_df, quarantine_df, valid_df


def _write_partition(df: DataFrame, path: str, batch_date: str) -> None:
    """Replace only this `_batch_date` partition (idempotent re-runs and backfills)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .save(path)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, DataFrame]:
    """Build `silver/silver_invoices` and `silver/silver_expenses` for one `batch_date`."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    def path(*parts: str) -> str:
        return join_path(lakehouse, *parts)

    projects_df = spark.read.format("delta").load(path("silver", "silver_projects"))
    fx_to_eur = (
        spark.read.format("delta")
        .load(path("silver", "silver_fx_rates_daily"))
        .filter(F.col("currency_to") == "EUR")
        .select(
            "rate_date", F.col("currency_from").alias("currency"), F.col("rate").alias("fx_rate")
        )
    )

    invoices_df, invoices_quarantine = transform_invoices(
        _read_bronze_day(spark, path("bronze", "invoices"), batch_date), projects_df, fx_to_eur
    )
    expenses_df, expenses_quarantine, expenses_valid = transform_expenses(
        _read_bronze_day(spark, path("bronze", "expenses"), batch_date), fx_to_eur
    )
    cached = (invoices_df, invoices_quarantine, expenses_df, expenses_quarantine)
    for df in cached:
        df.cache()

    # try/finally: release the cache even when the DQ gate fails, so a long backfill in
    # one shared Spark session (`transform_all`) does not keep every day in memory.
    try:
        scope = {"run_id": resolved_run_id, "batch_date": batch_date, "layer": "silver"}
        invoices_scope = {**scope, "table_name": "silver_invoices"}
        expenses_scope = {**scope, "table_name": "silver_expenses"}
        results = [
            check_zero_null_eur(invoices_df, "amount_eur", **invoices_scope),
            check_unique_key(invoices_df, ["inv_id"], **invoices_scope),
            check_quarantine_ratio(
                invoices_df.count(), invoices_quarantine.count(), **invoices_scope
            ),
            check_zero_null_eur(expenses_df, "amount_eur", **expenses_scope),
            check_unique_key(expenses_df, ["exp_id"], **expenses_scope),
            check_quarantine_ratio(
                expenses_df.count(), expenses_quarantine.count(), **expenses_scope
            ),
            check_duplicate_rate(
                expenses_valid.count(), expenses_df.count(), max_ratio=0.10, **expenses_scope
            ),
        ]
        write_audit_results(spark, results, path("dq", "dq_audit_results"))
        enforce_dq_gate(results)  # raises before writing, so a failing batch never lands

        _write_partition(invoices_df, path("silver", "silver_invoices"), batch_date)
        _write_partition(invoices_quarantine, path("silver_quarantine", "invoices"), batch_date)
        _write_partition(expenses_df, path("silver", "silver_expenses"), batch_date)
        _write_partition(expenses_quarantine, path("silver_quarantine", "expenses"), batch_date)
    finally:
        for df in cached:
            df.unpersist()

    return {
        "silver_invoices": invoices_df,
        "invoices_quarantine": invoices_quarantine,
        "silver_expenses": expenses_df,
        "expenses_quarantine": expenses_quarantine,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices and silver_expenses.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices-expenses")
    try:
        outputs = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        counts = ", ".join(f"{name}={df.count()}" for name, df in outputs.items())
        print(f"Silver invoices & expenses complete for batch_date={args.batch_date}: {counts}")
    finally:
        spark.stop()
