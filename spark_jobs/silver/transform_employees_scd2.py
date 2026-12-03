"""Build employee SCD2 history from daily Bronze snapshots."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.bronze.ingest_hr import EMPLOYEES_RAW_SCHEMA
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TRACKED = ("department", "role", "hourly_rate_eur", "is_active", "termination_date", "churn_type")
TYPES = {
    "hourly_rate_eur": "double",
    "distance_km": "double",
    "is_active": "boolean",
    "hire_date": "date",
    "last_promotion_date": "date",
    "termination_date": "date",
    "snapshot_date": "date",
}
OPTIONAL = {"manager_id", "termination_date", "churn_type"}
DOMAINS = {
    "department": ("Engineering", "Data", "Consulting", "Sales", "Finance", "Operations"),
    "seniority_level": ("Junior", "Mid", "Senior", "Lead", "Principal"),
    "work_mode": ("Remote", "Hybrid", "Onsite"),
    "churn_type": ("voluntary", "involuntary"),
}


def classify(raw: DataFrame) -> DataFrame:
    fields = EMPLOYEES_RAW_SCHEMA.fieldNames()
    cleaned = []
    reasons = []
    for name in fields:
        value = F.trim(F.col(name))
        value = F.when(value != "", value)
        parsed = F.expr(f"try_cast(trim({name}) as {TYPES[name]})") if name in TYPES else value
        invalid = parsed.isNull()
        if name in OPTIONAL:
            invalid = value.isNotNull() & invalid
        if name in DOMAINS:
            invalid = invalid | ~parsed.isin(*DOMAINS[name])
        cleaned.append(parsed.alias(name))
        reasons.append(F.when(invalid, F.lit(f"invalid_{name}")))

    snapshot = raw.select("*", F.struct(*cleaned).alias("employee"))
    day = Window.partitionBy("employee.emp_id", "_batch_date")
    reasons.extend(
        [
            F.when(
                F.col("employee.snapshot_date") != F.col("_batch_date"), "snapshot_date_mismatch"
            ),
            F.when(F.count("*").over(day) > 1, "duplicate_employee_snapshot"),
        ]
    )
    return snapshot.withColumn("dq_reasons", F.filter(F.array(*reasons), lambda r: r.isNotNull()))


def build_history(valid: DataFrame, horizon: date) -> DataFrame:
    timeline = Window.partitionBy("emp_id").orderBy("snapshot_date")
    state = F.struct(*TRACKED)
    changes = valid.withColumn("_previous", F.lag(state).over(timeline)).where(
        ~state.eqNullSafe(F.col("_previous"))
    )
    return (
        changes.drop("_previous")
        .withColumn("valid_from", F.col("snapshot_date"))
        .withColumn("valid_to", F.lead("snapshot_date").over(timeline))
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn("_processed_through", F.lit(horizon))
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    requested = date.fromisoformat(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    table = "silver_employees_scd2"
    output = join_path(root, "silver", table)
    horizon = requested
    if DeltaTable.isDeltaTable(spark, output):
        published = spark.read.format("delta").load(output)
        previous = published.agg(F.max("_processed_through")).first()[0]
        if previous:
            horizon = max(previous, requested)

    bronze = spark.read.format("delta").load(join_path(root, "bronze", "employees"))
    raw = bronze.where(F.col("_batch_date") <= F.lit(horizon))
    if raw.where(F.col("_batch_date") == F.lit(requested)).isEmpty():
        raise ValueError(f"Missing Bronze employee snapshot for {requested}")

    rows = classify(raw)
    valid = rows.where(F.size("dq_reasons") == 0).select("employee.*")
    history = build_history(valid, horizon).cache()
    try:
        timeline = Window.partitionBy("emp_id").orderBy("valid_from")
        checks = history.withColumn("_next", F.lead("valid_from").over(timeline))
        overlap = F.col("_next").isNotNull() & (
            F.col("valid_to").isNull() | (F.col("valid_to") > F.col("_next"))
        )
        stats = checks.agg(
            F.count("*").alias("total"),
            (F.count("*") - F.countDistinct("emp_id", "valid_from")).alias("duplicate_keys"),
            F.count(F.when(overlap, 1)).alias("overlapping_intervals"),
        ).first()
        results = [
            DQCheckResult(
                run_id=run_id or f"manual-{batch_date}",
                batch_date=requested,
                layer="silver",
                table_name=table,
                check_name=name,
                severity="ERROR",
                status="FAIL" if stats[name] else "PASS",
                failed_count=stats[name],
                total_count=stats.total,
                checked_at=datetime.now(timezone.utc),
            )
            for name in ("duplicate_keys", "overlapping_intervals")
        ]
        write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
        enforce_dq_gate(results)
        rejected = rows.where(F.size("dq_reasons") > 0).drop("employee")
        rejected.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(
            join_path(root, "silver_quarantine", "employees")
        )
        if not stats.total:
            raise ValueError("No valid employee snapshots to publish")
        history.write.format("delta").mode("overwrite").save(output)
    finally:
        history.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_employees_scd2.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-employees-scd2")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
