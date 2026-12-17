"""Gold mart `gold_department_finance`: expenses per department, category and month.

Grain: `(department, category, year_month)`.
- `total_expense_eur`, `expense_count` from `silver_expenses` (deduplicated, in EUR).
- Department context for the same month (repeated on every category row of that department,
  so the dashboard can filter by category without a second table):
  - `headcount`: employees active in the department at the end of the month (or on the last
    day we have data for, in the current month), from `silver_employees_scd2`.
  - `billable_hours`: timesheet hours booked by the department's employees, using the
    department each employee had on `work_date` (point-in-time SCD2 join).
  - `billable_utilization_pct` = billable hours / (headcount x 8 h x working days in the
    month) where working days = weekdays that have timesheet data.

DQ: unique `(department, category, year_month)`, non-negative expense totals.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_in_range, check_unique_key
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold.common import (
    publish,
    read_silver,
    safe_pct,
    timesheets_point_in_time,
    year_month,
)

TABLE = "gold_department_finance"
HOURS_PER_DAY = 8.0


def build(expenses: DataFrame, employees: DataFrame, priced_timesheets: DataFrame) -> DataFrame:
    spend = (
        expenses.withColumn("year_month", year_month("expense_date"))
        .groupBy("department", "category", "year_month")
        .agg(
            F.round(F.sum("amount_eur"), 2).alias("total_expense_eur"),
            F.count("*").alias("expense_count"),
        )
    )

    # Month-end snapshot date, capped at the last day we have data for.
    last_data_day = employees.agg(F.max("snapshot_date").alias("d"))
    months = (
        spend.select("year_month")
        .distinct()
        .crossJoin(last_data_day)
        .withColumn(
            "as_of",
            F.least(F.last_day(F.to_date(F.concat("year_month", F.lit("-01")))), F.col("d")),
        )
        .drop("d")
    )
    active_at_month_end = (
        months.join(
            employees,
            (employees.valid_from <= months.as_of)
            & (employees.valid_to.isNull() | (employees.valid_to > months.as_of)),
        )
        .where(F.col("is_active"))
        .groupBy("department", "year_month")
        .agg(F.countDistinct("emp_id").alias("headcount"))
    )

    ts_by_month = priced_timesheets.withColumn("year_month", year_month("work_date"))
    working_days = (
        ts_by_month.where(F.dayofweek("work_date").between(2, 6))
        .groupBy("year_month")
        .agg(F.countDistinct("work_date").alias("working_days"))
    )
    hours = ts_by_month.groupBy("department", "year_month").agg(
        F.sum("hours").alias("billable_hours")
    )

    capacity = (
        active_at_month_end.join(hours, ["department", "year_month"], "full")
        .join(working_days, "year_month", "left")
        .na.fill(0, ["headcount", "working_days"])
        .na.fill(0.0, ["billable_hours"])
        .withColumn(
            "billable_utilization_pct",
            safe_pct(
                F.col("billable_hours"),
                F.col("headcount") * F.col("working_days") * F.lit(HOURS_PER_DAY),
            ),
        )
    )
    return spend.join(capacity, ["department", "year_month"], "left").select(
        "department",
        "category",
        "year_month",
        "total_expense_eur",
        "expense_count",
        "headcount",
        F.round("billable_hours", 2).alias("billable_hours"),
        "working_days",
        "billable_utilization_pct",
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_department_finance` from the current Silver tables."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    scope = {
        "run_id": run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}",
        "batch_date": batch_date,
        "layer": "gold",
        "table_name": TABLE,
    }
    gold = build(
        read_silver(spark, lakehouse, "silver_expenses"),
        read_silver(spark, lakehouse, "silver_employees_scd2"),
        timesheets_point_in_time(spark, lakehouse),
    ).cache()
    try:
        results = [
            check_unique_key(gold, ["department", "category", "year_month"], **scope),
            check_in_range(gold, "total_expense_eur", 0, float("inf"), **scope),
        ]
        publish(spark, gold, lakehouse, TABLE, results)
    finally:
        gold.unpersist()
    return gold


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-build-department-finance")
    try:
        df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"gold/{TABLE}: {df.count()} rows for batch_date={args.batch_date}")
    finally:
        spark.stop()
