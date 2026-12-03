"""Silver FX calendar spine & LOCF forward-fill for `silver_fx_rates_daily`.

Follows the reference pattern of `transform_clients.py`:
- Cast the raw Bronze strings (`rate_date` -> DATE, `rate` -> DOUBLE).
- Quarantine invalid rows (`silver_quarantine/fx_rates`) with `dq_reasons: array<string>`.
- Deterministic deduplication per `(rate_date, currency_from, currency_to)`.
- Hard DQ gate: zero NULL rates, persisted to `dq/dq_audit_results`.

FX files only arrive on weekdays. A calendar spine (every day x every currency pair) is
left-joined with the valid rates, and missing days (weekends/holidays) are forward-filled
from the most recent business day with `last(rate, ignorenulls=True)` (LOCF).

The table is rebuilt in full on every run: forward-fill needs the previous days, and the
table stays tiny (6 pairs x 365 days ~ 2,200 rows per year). The spine ends at the later
of `batch_date` and the newest Bronze rate, so a backfill of an older day never shrinks it.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

VALID_CURRENCIES = ("EUR", "USD", "CZK")


def _evaluate(bronze_df: DataFrame) -> DataFrame:
    """Cast raw strings and collect the reasons a row is invalid."""
    typed_df = bronze_df.select(
        F.to_date(F.trim("rate_date"), "yyyy-MM-dd").alias("rate_date"),
        F.upper(F.trim("currency_from")).alias("currency_from"),
        F.upper(F.trim("currency_to")).alias("currency_to"),
        F.trim("rate").cast("double").alias("rate"),
        F.col("rate").alias("rate_raw"),
        "_batch_date",
        "_ingested_at",
    )

    def invalid_currency(column: str):
        # `isin` returns NULL for a NULL value, so NULL must be checked explicitly.
        return F.col(column).isNull() | ~F.col(column).isin(*VALID_CURRENCIES)

    reason_exprs = F.array(
        F.when(F.col("rate_date").isNull(), F.lit("invalid_rate_date")),
        F.when(invalid_currency("currency_from"), F.lit("invalid_currency_from")),
        F.when(invalid_currency("currency_to"), F.lit("invalid_currency_to")),
        F.when(F.col("currency_from") == F.col("currency_to"), F.lit("same_currency_pair")),
        F.when(F.col("rate").isNull() | (F.col("rate") <= 0), F.lit("invalid_rate")),
    )
    return typed_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda reason: reason.isNotNull())
    )


def _forward_fill(valid_df: DataFrame, end_date: str) -> DataFrame:
    """Build a day x pair spine from the first rate to `end_date` and forward-fill gaps."""
    pairs = valid_df.select("currency_from", "currency_to").distinct()
    spine = (
        valid_df.agg(F.min("rate_date").alias("start_date"))
        .select(
            F.explode(F.sequence(F.col("start_date"), F.to_date(F.lit(end_date)))).alias(
                "rate_date"
            )
        )
        .crossJoin(pairs)
    )
    rates = valid_df.select(
        "rate_date",
        "currency_from",
        "currency_to",
        "rate",
        F.col("rate_date").alias("source_rate_date"),
    )

    locf_window = (
        Window.partitionBy("currency_from", "currency_to")
        .orderBy("rate_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        spine.join(rates, ["rate_date", "currency_from", "currency_to"], "left")
        .withColumn("is_filled", F.col("rate").isNull())
        .withColumn("rate", F.last("rate", ignorenulls=True).over(locf_window))
        .withColumn(
            "source_rate_date", F.last("source_rate_date", ignorenulls=True).over(locf_window)
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Rebuild `silver/silver_fx_rates_daily` and `silver_quarantine/fx_rates`."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "fx_rates")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_fx_rates_daily")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "fx_rates")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    evaluated_df = _evaluate(spark.read.format("delta").load(bronze_path)).cache()
    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)

    # Same day & pair delivered twice -> keep the most recently ingested rate.
    dedup_window = Window.partitionBy("rate_date", "currency_from", "currency_to").orderBy(
        F.col("_ingested_at").desc(), F.col("rate").asc()
    )
    valid_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "dq_reasons", "rate_raw")
    )

    newest_rate_date = valid_df.agg(F.max("rate_date")).first()[0]
    end_date = max(batch_date, newest_rate_date.isoformat()) if newest_rate_date else batch_date
    daily_df = _forward_fill(valid_df, end_date)

    dq_result = check_not_null(
        daily_df,
        "rate",
        run_id=resolved_run_id,
        batch_date=batch_date,
        layer="silver",
        table_name="silver_fx_rates_daily",
        severity="ERROR",
    )
    write_audit_results(spark, [dq_result], audit_path)
    enforce_dq_gate([dq_result])  # fail before writing, so a bad run never lands in Silver

    # Full rebuild: both tables are recomputed from all of Bronze, so overwrite is idempotent.
    daily_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        silver_path
    )
    (
        quarantine_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("_batch_date")
        .save(quarantine_path)
    )

    evaluated_df.unpersist()
    return daily_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    try:
        daily_df, quarantine_df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(
            f"Silver fx_rates complete for batch_date={args.batch_date}: "
            f"rows={daily_df.count()}, quarantined={quarantine_df.count()}"
        )
    finally:
        spark.stop()
