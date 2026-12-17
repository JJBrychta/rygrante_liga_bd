"""Bronze DQ gate: stop the pipeline before Silver when a day's Bronze load is incomplete.

Runs after all Bronze ingest tasks for one `batch_date` and checks the persisted Delta
tables (not the landing files), so it also catches a write that silently produced nothing:

- Mandatory daily tables (`employees`, `timesheets`, `invoices`, `expenses`, `crm_events`):
  the `batch_date` partition is not empty (ERROR). Bronze skips a missing landing file
  instead of failing, so this is where a missing daily drop is caught.
- `fx_rates`: same, but an empty Saturday/Sunday passes (rates are published on weekdays).
- Full-load tables (`clients`, `projects`, `survey_questions`): the snapshot is not empty.
- Every table: the metadata columns `_ingested_at` and `_source_file` are never NULL in
  the `batch_date` partition (ERROR).
- `employee_surveys` only exists from the first survey wave day (2026-01-09) and only has
  rows on wave days, so it gets the metadata check only, and only once the table exists.

Results go to `dq/dq_audit_results` (layer `bronze`); any failed ERROR check raises
`DQGateFailedError`, which fails the Airflow task and blocks Silver.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dq.checks import check_min_row_count, check_non_empty_partition
from dq.framework import (
    DQCheckResult,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

MANDATORY_DAILY = ["employees", "timesheets", "invoices", "expenses", "crm_events"]
WEEKDAY_ONLY_DAILY = ["fx_rates"]
FULL_LOAD = ["clients", "projects", "survey_questions"]
OPTIONAL_DAILY = ["employee_surveys"]
METADATA_COLUMNS = ["_ingested_at", "_source_file"]


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    """Check the Bronze tables for `batch_date`, write the audit rows, enforce the gate."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    results: list[DQCheckResult] = []

    for table in MANDATORY_DAILY + WEEKDAY_ONLY_DAILY + FULL_LOAD + OPTIONAL_DAILY:
        path = join_path(lakehouse, "bronze", table)
        scope = {"run_id": run_id, "batch_date": batch_date, "layer": "bronze", "table_name": table}
        if not DeltaTable.isDeltaTable(spark, path):
            if table in OPTIONAL_DAILY:
                continue  # no survey wave has been delivered yet
            df = spark.createDataFrame([], "_batch_date date")  # missing table = empty
        else:
            df = spark.read.format("delta").load(path)

        if table in FULL_LOAD:
            results.append(check_min_row_count(df, **scope))
        elif table not in OPTIONAL_DAILY:
            results.append(
                check_non_empty_partition(
                    df, allow_weekends_empty=table in WEEKDAY_ONLY_DAILY, **scope
                )
            )

        day = df.where(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
        for column in METADATA_COLUMNS:
            if column in day.columns:
                results.append(check_not_null(day, column, **scope))

    write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze DQ gate for one batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("dq-bronze-gate")
    try:
        checks = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"[dq_bronze_gate] {len(checks)} checks passed for batch_date={args.batch_date}")
    finally:
        spark.stop()
