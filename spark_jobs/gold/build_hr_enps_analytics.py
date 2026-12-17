"""Gold mart `gold_hr_enps_analytics`: eNPS, survey drivers and attrition per employee group.

Grain: `(department, seniority_level, work_mode, survey_wave)`.
- Each survey response gets the respondent's SCD2 attributes valid on the submission date.
- `respondent_count`, `promoters` (Q01 9-10), `passives` (7-8), `detractors` (0-6) and
  `enps_score` = (% promoters - % detractors), from -100 to +100.
- `avg_q02_work_life_balance` ... `avg_q10_recognition`: average 1-5 score per driver,
  from `silver_survey_answers`.
- `headcount`, `voluntary_attrition_rate`, `involuntary_attrition_rate`: over all employees,
  grouped by the attributes of their latest SCD2 version (where they were when they left),
  in % of the group. Groups with no survey respondents do not appear (the grain needs a wave).

DQ: unique grain key, `enps_score` within [-100, 100].
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_in_range, check_unique_key
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold.common import publish, read_silver, safe_pct

TABLE = "gold_hr_enps_analytics"
GROUP = ["department", "seniority_level", "work_mode"]
DRIVERS = {
    "Q02": "avg_q02_work_life_balance",
    "Q03": "avg_q03_compensation_fairness",
    "Q04": "avg_q04_manager_support",
    "Q05": "avg_q05_career_growth",
    "Q06": "avg_q06_role_clarity",
    "Q07": "avg_q07_team_collaboration",
    "Q08": "avg_q08_tools_and_processes",
    "Q09": "avg_q09_leadership_vision",
    "Q10": "avg_q10_recognition",
}


def _with_attributes_at_submission(rows: DataFrame, employees: DataFrame) -> DataFrame:
    emp = employees.select("emp_id", *GROUP, "valid_from", "valid_to")
    valid_then = (
        (rows.emp_id == emp.emp_id)
        & (rows.submitted_date >= emp.valid_from)
        & (emp.valid_to.isNull() | (rows.submitted_date < emp.valid_to))
    )
    return rows.join(emp, valid_then, "inner").drop(emp.emp_id)


def build(responses: DataFrame, answers: DataFrame, employees: DataFrame) -> DataFrame:
    resp = _with_attributes_at_submission(
        responses.select("survey_id", "emp_id", "survey_wave", "submitted_date", "enps_score"),
        employees,
    )
    enps = resp.groupBy(*GROUP, "survey_wave").agg(
        F.count("*").alias("respondent_count"),
        F.count(F.when(F.col("enps_score") >= 9, 1)).alias("promoters"),
        F.count(F.when(F.col("enps_score").between(7, 8), 1)).alias("passives"),
        F.count(F.when(F.col("enps_score") <= 6, 1)).alias("detractors"),
    )
    enps = enps.withColumn(
        "enps_score",
        F.round((F.col("promoters") - F.col("detractors")) / F.col("respondent_count") * 100, 1),
    )

    drivers = (
        answers.select("survey_id", "question_id", "numeric_score")
        .where(F.col("question_id").isin(*DRIVERS))
        .join(resp.select("survey_id", *GROUP, "survey_wave"), "survey_id")
        .groupBy(*GROUP, "survey_wave")
        .pivot("question_id", list(DRIVERS))
        .agg(F.round(F.avg("numeric_score"), 2))
    )
    for question, column in DRIVERS.items():
        drivers = drivers.withColumnRenamed(question, column)

    latest = Window.partitionBy("emp_id").orderBy(F.col("valid_from").desc())
    attrition = (
        employees.withColumn("_rn", F.row_number().over(latest))
        .where(F.col("_rn") == 1)
        .groupBy(*GROUP)
        .agg(
            F.count("*").alias("headcount"),
            F.count(F.when(F.col("churn_type") == "voluntary", 1)).alias("_voluntary"),
            F.count(F.when(F.col("churn_type") == "involuntary", 1)).alias("_involuntary"),
        )
        .withColumn("voluntary_attrition_rate", safe_pct(F.col("_voluntary"), F.col("headcount")))
        .withColumn(
            "involuntary_attrition_rate", safe_pct(F.col("_involuntary"), F.col("headcount"))
        )
        .drop("_voluntary", "_involuntary")
    )

    return (
        enps.join(drivers, [*GROUP, "survey_wave"], "left")
        .join(attrition, GROUP, "left")
        .select(
            *GROUP,
            "survey_wave",
            "respondent_count",
            "promoters",
            "passives",
            "detractors",
            "enps_score",
            *DRIVERS.values(),
            "headcount",
            "voluntary_attrition_rate",
            "involuntary_attrition_rate",
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_hr_enps_analytics` from the Silver survey and employee tables."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    scope = {
        "run_id": run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}",
        "batch_date": batch_date,
        "layer": "gold",
        "table_name": TABLE,
    }
    gold = build(
        read_silver(spark, lakehouse, "silver_survey_responses"),
        read_silver(spark, lakehouse, "silver_survey_answers"),
        read_silver(spark, lakehouse, "silver_employees_scd2"),
    ).cache()
    try:
        results = [
            check_unique_key(gold, [*GROUP, "survey_wave"], **scope),
            check_in_range(gold, "enps_score", -100, 100, **scope),
        ]
        publish(spark, gold, lakehouse, TABLE, results)
    finally:
        gold.unpersist()
    return gold


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-build-hr-enps-analytics")
    try:
        df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"gold/{TABLE}: {df.count()} rows for batch_date={args.batch_date}")
    finally:
        spark.stop()
