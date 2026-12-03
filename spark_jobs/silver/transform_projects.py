"""Silver transformation & quarantine job for the `projects` full-load dimension.

Follows the reference pattern of `transform_clients.py`:
- Clean strings and cast `budget_eur` to DOUBLE.
- Quarantine invalid rows (`silver_quarantine/projects`) with `dq_reasons: array<string>`.
- Deterministic deduplication by `project_id`; full overwrite (full-load dimension).
- Hard DQ gate: non-null `project_id`, persisted to `dq/dq_audit_results`.

`silver_projects` is the reference table for the invoice orphan check (`left_anti`) and
provides `budget_eur` to Gold project profitability.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

VALID_PROJECT_STATUSES = ("Planned", "Active", "Completed", "OnHold")


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Transform `bronze/projects` into `silver/silver_projects` and its quarantine."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "projects")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_projects")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "projects")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    normalized_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .withColumn("project_id", _clean_str("project_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("budget_eur_raw", F.col("budget_eur").cast("string"))
        .withColumn("budget_eur", F.trim(F.col("budget_eur").cast("string")).cast("double"))
        .withColumn("status", _clean_str("status"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    reason_exprs = F.array(
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(
            F.col("budget_eur").isNull() | (F.col("budget_eur") < 0), F.lit("invalid_budget_eur")
        ),
        F.when(
            F.col("status").isNull() | ~F.col("status").isin(*VALID_PROJECT_STATUSES),
            F.lit("invalid_project_status"),
        ),
    )
    evaluated_df = normalized_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda reason: reason.isNotNull())
    )

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)

    dedup_window = Window.partitionBy("project_id").orderBy(
        F.col("_ingested_at").desc(), F.col("client_id").asc()
    )
    valid_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons", "budget_eur_raw")
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    dq_result = check_not_null(
        valid_df,
        "project_id",
        run_id=resolved_run_id,
        batch_date=batch_date,
        layer="silver",
        table_name="silver_projects",
        severity="ERROR",
    )
    write_audit_results(spark, [dq_result], audit_path)
    enforce_dq_gate([dq_result])  # fail before writing, so a bad run never lands in Silver

    valid_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        silver_path
    )
    (
        quarantine_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .save(quarantine_path)
    )
    return valid_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform bronze/projects into silver_projects.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-projects")
    try:
        valid_df, quarantine_df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(
            f"Silver projects complete for batch_date={args.batch_date}: "
            f"valid={valid_df.count()}, quarantined={quarantine_df.count()}"
        )
    finally:
        spark.stop()
