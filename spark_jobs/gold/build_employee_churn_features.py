"""Gold ML feature table `gold_employee_churn_features` (point-in-time, leak-free).

Grain: `emp_id`, one row per employee active on the feature cut-off date.

Every feature uses only data known on `FEATURE_CUTOFF` (day 17, the day after survey Wave 1
closes), so a model trained on it never sees the future:
- From the SCD2 version valid on the cut-off: `department`, `seniority_level`, `work_mode`,
  `distance_km`, `manager_id`, `hourly_rate_eur`, `tenure_years`, `months_since_promotion`
  and `compa_ratio` = hourly rate / median rate of active peers in the same
  `(department, seniority_level)`.
- From timesheets with `work_date <= cut-off`: `early_avg_daily_hours` (hours per day worked)
  and `early_weekend_work_days`.
- From survey Wave 1: `wave1_enps_score` and `wave1_q02` ... `wave1_q10` (NULL if the
  employee didn't answer).

Target: `churned_within_quarter` = 1 when the employee's `termination_date` falls within
the 90 days after the cut-off, else 0. It is the only column that looks forward.

DQ: unique `emp_id`, `compa_ratio` present and positive.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_in_range, check_unique_key
from dq.framework import check_not_null
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold.common import publish, read_silver

TABLE = "gold_employee_churn_features"
FEATURE_CUTOFF = date(2026, 1, 17)  # day 17: survey Wave 1 ran 2026-01-09 .. 2026-01-16
LABEL_HORIZON_DAYS = 90  # "within a quarter" after the cut-off
DRIVER_QUESTIONS = [f"Q{n:02d}" for n in range(2, 11)]


def build(
    employees: DataFrame,
    timesheets: DataFrame,
    responses: DataFrame,
    answers: DataFrame,
    cutoff: date = FEATURE_CUTOFF,
) -> DataFrame:
    cut = F.lit(cutoff)

    snapshot = employees.where(
        (F.col("valid_from") <= cut)
        & (F.col("valid_to").isNull() | (F.col("valid_to") > cut))
        & F.col("is_active")
    )
    peers = Window.partitionBy("department", "seniority_level")
    profile = snapshot.select(
        "emp_id",
        "department",
        "seniority_level",
        "work_mode",
        "distance_km",
        "manager_id",
        "hourly_rate_eur",
        F.round(F.datediff(cut, "hire_date") / 365.25, 2).alias("tenure_years"),
        F.round(F.months_between(cut, F.coalesce("last_promotion_date", "hire_date")), 1).alias(
            "months_since_promotion"
        ),
        F.round(F.col("hourly_rate_eur") / F.median("hourly_rate_eur").over(peers), 3).alias(
            "compa_ratio"
        ),
    )

    early_work = (
        timesheets.where(F.col("work_date") <= cut)
        .groupBy("emp_id")
        .agg(
            F.round(F.sum("hours") / F.countDistinct("work_date"), 2).alias(
                "early_avg_daily_hours"
            ),
            F.countDistinct(F.when(F.dayofweek("work_date").isin(1, 7), F.col("work_date"))).alias(
                "early_weekend_work_days"
            ),
        )
    )

    wave1 = responses.where((F.col("survey_wave") == 1) & (F.col("submitted_date") <= cut))
    wave1_enps = wave1.groupBy("emp_id").agg(F.max("enps_score").alias("wave1_enps_score"))
    wave1_drivers = (
        answers.select("survey_id", "emp_id", "question_id", "numeric_score")
        .join(wave1.select("survey_id"), "survey_id")
        .where(F.col("question_id").isin(*DRIVER_QUESTIONS))
        .groupBy("emp_id")
        .pivot("question_id", DRIVER_QUESTIONS)
        .agg(F.avg("numeric_score"))
    )
    for question in DRIVER_QUESTIONS:
        wave1_drivers = wave1_drivers.withColumnRenamed(question, f"wave1_{question.lower()}")

    end = F.lit(cutoff + timedelta(days=LABEL_HORIZON_DAYS))
    label = employees.groupBy("emp_id").agg(
        F.max(
            F.when(
                (F.col("termination_date") > cut) & (F.col("termination_date") <= end), 1
            ).otherwise(0)
        ).alias("churned_within_quarter")
    )

    return (
        profile.join(early_work, "emp_id", "left")
        .join(wave1_enps, "emp_id", "left")
        .join(wave1_drivers, "emp_id", "left")
        .join(label, "emp_id", "left")
        .na.fill(0, ["early_weekend_work_days", "churned_within_quarter"])
        .withColumn("feature_cutoff_date", cut)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_employee_churn_features` as of `FEATURE_CUTOFF`."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    scope = {
        "run_id": run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}",
        "batch_date": batch_date,
        "layer": "gold",
        "table_name": TABLE,
    }
    gold = build(
        read_silver(spark, lakehouse, "silver_employees_scd2"),
        read_silver(spark, lakehouse, "silver_timesheets"),
        read_silver(spark, lakehouse, "silver_survey_responses"),
        read_silver(spark, lakehouse, "silver_survey_answers"),
    ).cache()
    try:
        results = [
            check_unique_key(gold, ["emp_id"], **scope),
            check_not_null(gold, "compa_ratio", **scope),
            check_in_range(gold, "compa_ratio", 0.01, 100, **scope),
        ]
        publish(spark, gold, lakehouse, TABLE, results)
    finally:
        gold.unpersist()
    return gold


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-build-employee-churn-features")
    try:
        df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"gold/{TABLE}: {df.count()} rows for batch_date={args.batch_date}")
    finally:
        spark.stop()
