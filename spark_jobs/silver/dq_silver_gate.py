"""Silver DQ gate: stop the pipeline before Gold when the Silver layer is inconsistent.

Each Silver job already checks its own output before writing. This gate runs once after
*all* Silver tasks for one `batch_date` and re-reads the persisted tables, so it checks
the layer as a whole, the way Gold will read it:

- `silver_employees_scd2`: no overlapping versions and a unique `(emp_id, valid_from)`
  (ERROR). An overlap would price a timesheet hour twice in Gold.
- Every Silver table: its business key is unique across the whole table (ERROR), so
  re-runs and late duplicates never double-count.
- `silver_invoices`, `silver_expenses`: zero NULL `amount_eur` in the batch partition
  (ERROR); `silver_fx_rates_daily` has a non-NULL rate for `batch_date` (ERROR).
- Daily facts (`timesheets`, `invoices`, `expenses`, `crm_events`): the batch partition is
  not empty (ERROR).
- Quarantine ratio per daily table in the batch partition: WARN above 8 %.

Results go to `dq/dq_audit_results` with layer `silver_gate` (the jobs' own checks use
layer `silver`; a separate layer keeps the audit writer from replacing them). Any failed
ERROR check raises `DQGateFailedError`, which fails the Airflow task and blocks Gold.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_non_empty_partition,
    check_quarantine_ratio,
    check_scd2_no_overlaps,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

LAYER = "silver_gate"

# Silver table -> business key (unique across the whole table).
UNIQUE_KEYS: dict[str, list[str]] = {
    "silver_clients": ["client_id"],
    "silver_projects": ["project_id"],
    "silver_fx_rates_daily": ["rate_date", "currency_from", "currency_to"],
    "silver_employees_scd2": ["emp_id", "valid_from"],
    "silver_timesheets": ["ts_id"],
    "silver_invoices": ["inv_id"],
    "silver_expenses": ["exp_id"],
    "silver_crm_events": ["event_id"],
    "silver_survey_responses": ["survey_id"],
    "silver_survey_answers": ["survey_id", "question_id"],
}
NON_EMPTY_DAILY = ["silver_timesheets", "silver_invoices", "silver_expenses", "silver_crm_events"]
EUR_TABLES = ["silver_invoices", "silver_expenses"]
# Silver table -> its quarantine table (daily facts, compared in the batch partition).
QUARANTINE: dict[str, str] = {
    "silver_timesheets": "timesheets",
    "silver_invoices": "invoices",
    "silver_expenses": "expenses",
    "silver_crm_events": "crm_events",
    "silver_survey_responses": "survey_responses",
    "silver_survey_answers": "survey_answers",
}
OPTIONAL = {"silver_survey_responses", "silver_survey_answers"}  # exist from the first wave


def _read(spark: SparkSession, path: str) -> DataFrame | None:
    return spark.read.format("delta").load(path) if DeltaTable.isDeltaTable(spark, path) else None


def _day(df: DataFrame, batch_date: str) -> DataFrame:
    return df.where(F.col("_batch_date") == F.to_date(F.lit(batch_date)))


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    """Check the Silver layer for `batch_date`, write the audit rows, enforce the gate."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    results: list[DQCheckResult] = []

    def scope(table: str) -> dict[str, str]:
        return {"run_id": run_id, "batch_date": batch_date, "layer": LAYER, "table_name": table}

    for table, key in UNIQUE_KEYS.items():
        df = _read(spark, join_path(lakehouse, "silver", table))
        if df is None:
            if table in OPTIONAL:
                continue
            df = spark.createDataFrame([], ", ".join(f"{c} string" for c in key))
            results.append(
                check_non_empty_partition(
                    df.withColumn("_batch_date", F.lit(None).cast("date")), **scope(table)
                )
            )
            continue

        results.append(check_unique_key(df, key, **scope(table)))
        if table == "silver_employees_scd2":
            results.append(check_scd2_no_overlaps(df, **scope(table)))
        if table == "silver_fx_rates_daily":
            rates = df.where(F.col("rate_date") == F.to_date(F.lit(batch_date)))
            results.append(
                check_non_empty_partition(
                    rates.withColumn("_batch_date", F.col("rate_date")), **scope(table)
                )
            )
            results.append(check_not_null(rates, "rate", **scope(table)))
        if table in NON_EMPTY_DAILY:
            results.append(check_non_empty_partition(df, **scope(table)))
        if table in EUR_TABLES:
            results.append(check_zero_null_eur(_day(df, batch_date), "amount_eur", **scope(table)))
        if table in QUARANTINE:
            quarantine = _read(spark, join_path(lakehouse, "silver_quarantine", QUARANTINE[table]))
            quarantined = _day(quarantine, batch_date).count() if quarantine is not None else 0
            results.append(
                check_quarantine_ratio(_day(df, batch_date).count(), quarantined, **scope(table))
            )

    write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Silver DQ gate for one batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("dq-silver-gate")
    try:
        checks = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"[dq_silver_gate] {len(checks)} checks passed for batch_date={args.batch_date}")
    finally:
        spark.stop()
