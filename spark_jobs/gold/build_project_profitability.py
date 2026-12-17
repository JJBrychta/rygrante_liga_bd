"""Gold mart `gold_project_profitability`: revenue vs labor cost per project and month.

Grain: `(project_id, year_month)`.
- Revenue from `silver_invoices` (valid, non-orphan, already in EUR), by `issued_date` month:
  `invoiced_revenue_eur` (amount >= 0), `credit_notes_eur` (amount < 0, negative) and
  `net_revenue_eur` = their sum.
- Labor from `silver_timesheets` joined to `silver_employees_scd2` with the hourly rate valid
  on `work_date` (point-in-time, half-open intervals): `billable_hours`, `labor_cost_eur`.
- `gross_margin_eur` = net revenue - labor cost; `gross_margin_pct` = margin / net revenue
  (NULL when net revenue is 0).
- `budget_utilization_pct` = cumulative labor cost up to and including the month / project
  budget (from `silver_projects`), so it shows how much of the budget has been burnt so far.

DQ: unique `(project_id, year_month)`, every timesheet priced (no NULL rate), and Gold net
revenue reconciles with the Silver invoices total (zero unexplained EUR loss).
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_reconciliation, check_unique_key
from dq.framework import check_not_null
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold.common import (
    publish,
    read_silver,
    safe_pct,
    timesheets_point_in_time,
    year_month,
)

TABLE = "gold_project_profitability"


def build(invoices: DataFrame, priced_timesheets: DataFrame, projects: DataFrame) -> DataFrame:
    revenue = (
        invoices.withColumn("year_month", year_month("issued_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum(F.when(F.col("amount") >= 0, F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(F.col("amount") < 0, F.col("amount_eur")).otherwise(0.0)).alias(
                "credit_notes_eur"
            ),
            F.sum("amount_eur").alias("net_revenue_eur"),
            F.count("*").alias("invoice_count"),
        )
    )
    labor = (
        priced_timesheets.withColumn("year_month", year_month("work_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("labor_cost_eur"),
        )
    )

    months = Window.partitionBy("project_id").orderBy("year_month")
    return (
        revenue.join(labor, ["project_id", "year_month"], "full")
        .na.fill(
            0.0,
            [
                "invoiced_revenue_eur",
                "credit_notes_eur",
                "net_revenue_eur",
                "billable_hours",
                "labor_cost_eur",
            ],
        )
        .na.fill(0, ["invoice_count"])
        .join(
            projects.select("project_id", "client_id", "budget_eur", "status"), "project_id", "left"
        )
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn(
            "gross_margin_pct", safe_pct(F.col("gross_margin_eur"), F.col("net_revenue_eur"))
        )
        .withColumn("cumulative_labor_cost_eur", F.sum("labor_cost_eur").over(months))
        .withColumn(
            "budget_utilization_pct",
            safe_pct(F.col("cumulative_labor_cost_eur"), F.col("budget_eur")),
        )
        .select(
            "project_id",
            "year_month",
            "client_id",
            "status",
            "invoice_count",
            *[
                F.round(c, 2).alias(c)
                for c in (
                    "invoiced_revenue_eur",
                    "credit_notes_eur",
                    "net_revenue_eur",
                    "billable_hours",
                    "labor_cost_eur",
                    "gross_margin_eur",
                )
            ],
            "gross_margin_pct",
            "budget_eur",
            F.round("cumulative_labor_cost_eur", 2).alias("cumulative_labor_cost_eur"),
            "budget_utilization_pct",
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_project_profitability` from the current Silver tables."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    scope = {
        "run_id": run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}",
        "batch_date": batch_date,
        "layer": "gold",
        "table_name": TABLE,
    }

    invoices = read_silver(spark, lakehouse, "silver_invoices")
    priced = timesheets_point_in_time(spark, lakehouse).cache()
    gold = build(invoices, priced, read_silver(spark, lakehouse, "silver_projects")).cache()
    try:
        silver_total = invoices.agg(F.sum("amount_eur")).first()[0] or 0.0
        gold_total = gold.agg(F.sum("net_revenue_eur")).first()[0] or 0.0
        results = [
            check_unique_key(gold, ["project_id", "year_month"], **scope),
            check_not_null(priced, "hourly_rate_eur", **scope),
            check_reconciliation(
                silver_total, gold_total, check_name="net_revenue_reconciles_silver", **scope
            ),
        ]
        publish(spark, gold, lakehouse, TABLE, results)
    finally:
        priced.unpersist()
        gold.unpersist()
    return gold


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-build-project-profitability")
    try:
        df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"gold/{TABLE}: {df.count()} rows for batch_date={args.batch_date}")
    finally:
        spark.stop()
