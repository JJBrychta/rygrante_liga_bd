"""Deduplicate daily Bronze timesheets and quarantine invalid employee work entries."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path


def classify_timesheets(batch: DataFrame, employees: DataFrame) -> DataFrame:
    hours_ok = F.col("hours").between(0, 24) & (F.col("hours") > 0)
    ranking = Window.partitionBy("ts_id").orderBy(
        F.when(hours_ok, 0).otherwise(1),
        *[
            F.col(name).asc_nulls_last()
            for name in (
                "hours",
                "emp_id",
                "project_id",
                "work_date",
                "_source_file",
                "_ingested_at",
            )
        ],
    )
    # Each missing key is a separate invalid input, even when several share a partition.
    chosen = (
        batch.withColumn("_rank", F.row_number().over(ranking))
        .where((F.col("_rank") == 1) | F.col("ts_id").isNull())
        .drop("_rank")
        .alias("ts")
    )
    emp = employees.alias("emp")
    matched = chosen.join(
        emp,
        (chosen.emp_id == emp.emp_id)
        & (chosen.work_date >= emp.valid_from)
        & (emp.valid_to.isNull() | (chosen.work_date < emp.valid_to)),
        "left",
    )
    reasons = F.array(
        F.when(chosen.ts_id.isNull(), "missing_ts_id"),
        F.when(chosen.project_id.isNull(), "missing_project_id"),
        F.when(hours_ok.isNull() | ~hours_ok, "invalid_hours"),
        F.when(chosen.work_date.isNull(), "missing_work_date"),
        F.when(chosen.work_date.isNotNull() & emp.emp_id.isNull(), "missing_employee_version"),
        F.when(chosen.work_date >= emp.termination_date, "post_termination"),
    )
    return matched.select("ts.*", F.filter(reasons, lambda r: r.isNotNull()).alias("dq_reasons"))


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    day = date.fromisoformat(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    batch = (
        spark.read.format("delta")
        .load(join_path(root, "bronze", "timesheets"))
        .where(F.col("_batch_date") == F.lit(day))
    )
    employees = spark.read.format("delta").load(join_path(root, "silver", "silver_employees_scd2"))
    horizon = employees.agg(F.max("_processed_through")).first()[0]
    if horizon is None or horizon < day:
        raise ValueError(f"Employee history must be processed through {day} before timesheets")

    rows = classify_timesheets(batch, employees).cache()
    scope = dict(
        run_id=run_id or f"manual-{day}",
        batch_date=day,
        layer="silver",
        table_name="silver_timesheets",
    )
    try:
        invalid = F.size("dq_reasons") > 0
        valid = rows.where(~invalid).drop("dq_reasons")
        rejected = rows.where(invalid)
        stats = rows.agg(
            F.count("*").alias("total"),
            F.count(F.when(invalid, 1)).alias("rejected"),
            F.count(F.when(F.array_contains("dq_reasons", "post_termination"), 1)).alias("zombies"),
        ).first()
        # Null IDs are kept individually for quarantine and never count as duplicates.
        inputs = batch.agg(
            F.count("*").alias("total"),
            (F.count("ts_id") - F.countDistinct("ts_id")).alias("duplicates"),
        ).first()
        results = [check_not_null(valid, "ts_id", **scope)]
        for name, severity, failures, total, triggered in (
            ("duplicate_rate", "WARN", inputs.duplicates, inputs.total, inputs.duplicates > 0),
            ("non_empty_batch", "ERROR", int(stats.total == 0), 1, stats.total == 0),
            (
                "quarantine_ratio",
                "WARN",
                stats.rejected,
                stats.total,
                stats.rejected > 0.08 * stats.total,
            ),
            ("zombie_timesheet_count", "WARN", stats.zombies, stats.total, stats.zombies > 0),
        ):
            status = ("FAIL" if severity == "ERROR" else "WARN") if triggered else "PASS"
            results.append(
                DQCheckResult(
                    **scope,
                    check_name=name,
                    severity=severity,
                    status=status,
                    failed_count=failures,
                    total_count=total,
                    checked_at=datetime.now(timezone.utc),
                )
            )
        write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
        enforce_dq_gate(results)
        for frame, layer, table in (
            (rejected, "silver_quarantine", "timesheets"),
            (valid, "silver", "silver_timesheets"),
        ):
            frame.write.format("delta").mode("overwrite").partitionBy("_batch_date").option(
                "replaceWhere", f"_batch_date = DATE '{day}'"
            ).save(join_path(root, layer, table))
    finally:
        rows.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform bronze/timesheets into silver_timesheets."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-timesheets")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
