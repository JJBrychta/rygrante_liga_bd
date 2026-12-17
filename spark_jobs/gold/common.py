"""Shared helpers for the Gold marts.

Every Gold table is a small aggregate, so each job rebuilds it in full from the current
Silver tables and overwrites it. That keeps re-runs and backfills idempotent with no
partition bookkeeping. `batch_date` only labels the DQ audit rows of the run.

Flow of every job: read Silver -> aggregate -> DQ checks -> gate -> write. The gate runs
before the write, so a failing run never replaces the last good Gold table.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import join_path


def read_silver(spark: SparkSession, lakehouse: str, table: str) -> DataFrame:
    return spark.read.format("delta").load(join_path(lakehouse, "silver", table))


def timesheets_point_in_time(spark: SparkSession, lakehouse: str) -> DataFrame:
    """Valid timesheets with the employee's SCD2 version valid on `work_date`.

    SCD2 intervals are half-open `[valid_from, valid_to)` (the open version has
    `valid_to IS NULL`), so each timesheet matches exactly one version and gets the
    hourly rate and department the employee had on that day.
    """
    ts = read_silver(spark, lakehouse, "silver_timesheets").alias("ts")
    emp = read_silver(spark, lakehouse, "silver_employees_scd2").alias("emp")
    valid_on_work_date = (
        (F.col("ts.emp_id") == F.col("emp.emp_id"))
        & (F.col("ts.work_date") >= F.col("emp.valid_from"))
        & (F.col("emp.valid_to").isNull() | (F.col("ts.work_date") < F.col("emp.valid_to")))
    )
    return ts.join(emp, valid_on_work_date, "left").select(
        "ts.ts_id",
        "ts.emp_id",
        "ts.project_id",
        "ts.work_date",
        "ts.hours",
        "emp.department",
        "emp.seniority_level",
        "emp.hourly_rate_eur",
    )


def year_month(column: str) -> Column:
    return F.date_format(F.col(column), "yyyy-MM")


def safe_pct(numerator: Column, denominator: Column) -> Column:
    """`numerator / denominator * 100`, NULL when the denominator is 0 or NULL."""
    return F.when(denominator != 0, F.round(numerator / denominator * 100, 2))


def publish(
    spark: SparkSession,
    df: DataFrame,
    lakehouse: str,
    table: str,
    results: Sequence[DQCheckResult],
) -> None:
    """Log the DQ results, stop on a failed hard check, then overwrite `gold/<table>`."""
    write_audit_results(spark, list(results), join_path(lakehouse, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    (
        df.withColumn("_gold_updated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(lakehouse, "gold", table))
    )
