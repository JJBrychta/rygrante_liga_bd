"""Gold DQ gate: validate all 5 Gold marts together before the reporting layer reads them.

Each Gold job already checks its own mart before writing (see `common.publish`). This gate
runs once after all 5 Gold tasks and re-reads the published tables, so the dashboard only
gets a consistent set of marts:

- Schema: every column the reporting layer relies on is present (ERROR).
- Not empty: each mart has at least one row (ERROR).
- Primary key: the mart's grain is unique (ERROR).
- KPI sanity bounds: eNPS within [-100, 100], percentages and counts within sensible
  ranges, the churn label is 0 or 1 (ERROR). NULLs are allowed (e.g. a % with a 0 base).

Results go to `dq/dq_audit_results` with layer `gold_gate` (the jobs' own checks use layer
`gold`; a separate layer keeps the audit writer from replacing them). Any failed ERROR
check raises `DQGateFailedError`, which fails the Airflow task.
"""

from __future__ import annotations

import argparse
import uuid
from dataclasses import dataclass, field

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from dq.checks import (
    check_in_range,
    check_min_row_count,
    check_required_columns,
    check_unique_key,
)
from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

LAYER = "gold_gate"
INF = float("inf")


@dataclass(frozen=True)
class MartContract:
    key: list[str]
    columns: list[str]
    bounds: dict[str, tuple[float, float]] = field(default_factory=dict)


CONTRACTS: dict[str, MartContract] = {
    "gold_project_profitability": MartContract(
        key=["project_id", "year_month"],
        columns=[
            "project_id",
            "year_month",
            "client_id",
            "status",
            "invoice_count",
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "net_revenue_eur",
            "billable_hours",
            "labor_cost_eur",
            "gross_margin_eur",
            "gross_margin_pct",
            "budget_eur",
            "cumulative_labor_cost_eur",
            "budget_utilization_pct",
            "_gold_updated_at",
        ],
        bounds={
            "invoice_count": (0, INF),
            "billable_hours": (0, INF),
            "labor_cost_eur": (0, INF),
            "budget_utilization_pct": (0, INF),
        },
    ),
    "gold_department_finance": MartContract(
        key=["department", "category", "year_month"],
        columns=[
            "department",
            "category",
            "year_month",
            "total_expense_eur",
            "expense_count",
            "headcount",
            "billable_hours",
            "working_days",
            "billable_utilization_pct",
            "_gold_updated_at",
        ],
        bounds={
            "total_expense_eur": (0, INF),
            "expense_count": (0, INF),
            "headcount": (0, INF),
            "billable_utilization_pct": (0, 200),
        },
    ),
    "gold_client_engagement": MartContract(
        key=["client_id", "client_tier", "event_type", "event_date"],
        columns=[
            "client_id",
            "client_tier",
            "event_type",
            "event_date",
            "event_count",
            "avg_api_latency_ms",
            "critical_ticket_count",
            "pipeline_arr_delta_eur",
            "_gold_updated_at",
        ],
        bounds={
            "event_count": (1, INF),
            "avg_api_latency_ms": (0, INF),
            "critical_ticket_count": (0, INF),
        },
    ),
    "gold_hr_enps_analytics": MartContract(
        key=["department", "seniority_level", "work_mode", "survey_wave"],
        columns=[
            "department",
            "seniority_level",
            "work_mode",
            "survey_wave",
            "respondent_count",
            "promoters",
            "passives",
            "detractors",
            "enps_score",
            "headcount",
            "voluntary_attrition_rate",
            "involuntary_attrition_rate",
            "_gold_updated_at",
        ],
        bounds={
            "respondent_count": (1, INF),
            "enps_score": (-100, 100),
            "voluntary_attrition_rate": (0, 100),
            "involuntary_attrition_rate": (0, 100),
        },
    ),
    "gold_employee_churn_features": MartContract(
        key=["emp_id"],
        columns=[
            "emp_id",
            "department",
            "seniority_level",
            "work_mode",
            "tenure_years",
            "compa_ratio",
            "wave1_enps_score",
            "churned_within_quarter",
            "feature_cutoff_date",
            "_gold_updated_at",
        ],
        bounds={
            "compa_ratio": (0.01, 100),
            "wave1_enps_score": (0, 10),
            "churned_within_quarter": (0, 1),
        },
    ),
}


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    """Check all Gold marts, write the audit rows, enforce the gate."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    results: list[DQCheckResult] = []

    for mart, contract in CONTRACTS.items():
        scope = {"run_id": run_id, "batch_date": batch_date, "layer": LAYER, "table_name": mart}
        path = join_path(lakehouse, "gold", mart)
        if DeltaTable.isDeltaTable(spark, path):
            df = spark.read.format("delta").load(path)
        else:
            df = spark.createDataFrame([], "_missing string")  # missing mart = empty, no columns

        results.append(check_required_columns(df, contract.columns, **scope))
        results.append(check_min_row_count(df, **scope))
        if all(column in df.columns for column in contract.columns):
            results.append(check_unique_key(df, contract.key, **scope))
            for column, (low, high) in contract.bounds.items():
                results.append(check_in_range(df, column, low, high, **scope))

    write_audit_results(spark, results, join_path(lakehouse, "dq", "dq_audit_results"))
    enforce_dq_gate(results)
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gold DQ gate over all 5 marts.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("dq-gold-gate")
    try:
        checks = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"[dq_gold_gate] {len(checks)} checks passed for batch_date={args.batch_date}")
    finally:
        spark.stop()
