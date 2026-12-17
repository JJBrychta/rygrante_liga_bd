"""Parameterized daily Medallion Lakehouse DAG skeleton.

Fully wired, following the dependency graph in `docs/STUDENT_ASSIGNMENT.md` (Section 4.4):

sense_landing_files -> 5 Bronze ingests -> dq_bronze_gate -> 8 Silver transforms (in
dependency order) -> dq_silver_gate -> 5 Gold marts (parallel) -> dq_gold_gate ->
refresh_reporting_layer

- The sensor fails when a mandatory landing file for `{{ ds }}` is missing (FX on weekdays
  only, surveys never required).
- Each gate (`spark_jobs/*/dq_*_gate.py`) writes its checks to `dq_audit_results` and
  fails the task on a failed ERROR check, which stops everything downstream.
- Every Spark task uses the shared `SPARK_SUBMIT` prefix (1 core / 512 MB per job); the
  schedule ends on 2026-09-27, the last day of landing data.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict) -> None:
    """Log structured failure context for Airflow task alerts/troubleshooting."""
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "Task failed: dag_id=%s task_id=%s logical_date=%s run_id=%s error=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        context.get("ds"),
        context.get("run_id"),
        exc,
    )


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}

# Shared prefix for every Spark task. The local worker has 2 cores and 2 GB: without a cap
# each job grabs every free core, so parallel tasks (e.g. the 5 Gold marts) queue behind
# each other. One core and 512 MB per job lets two jobs run side by side.
SPARK_SUBMIT = (
    'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
    "--conf spark.cores.max=1 --conf spark.executor.memory=512m "
)
GATE_ARGS = ' --batch-date "{{ ds }}" --run-id "{{ run_id }}"'

# Landing files that must exist before Bronze starts (paths under LANDING_ROOT).
# `employee_surveys` is never required: it only arrives on survey wave days.
LANDING_FULL_LOAD = [
    "clients/clients.csv",
    "projects/projects.csv",
    "survey_questions/survey_questions.json",
]
LANDING_DAILY = [
    "employees/date={{ ds }}/part-000.csv",
    "timesheets/date={{ ds }}/part-000.parquet",
    "invoices/date={{ ds }}/part-000.jsonl",
    "expenses/date={{ ds }}/part-000.csv",
    "crm_events/date={{ ds }}/part-000.jsonl",
]
LANDING_WEEKDAY_ONLY = "fx_rates/date={{ ds }}/part-000.json"  # no FX rates on weekends

# Fails (listing every missing file) instead of letting Bronze skip a missing drop.
# `%u` is the ISO weekday: 1 = Monday ... 6 = Saturday, 7 = Sunday.
SENSE_LANDING_FILES = (
    'L="${LANDING_ROOT:-/opt/workspace/data/landing}"; missing=0; '
    f"for f in {' '.join(LANDING_FULL_LOAD + LANDING_DAILY)}; do "
    '[ -f "$L/$f" ] || { echo "Missing landing file: $L/$f"; missing=1; }; done; '
    "if [ \"{{ macros.ds_format(ds, '%Y-%m-%d', '%u') }}\" -le 5 ]; then "
    f'[ -f "$L/{LANDING_WEEKDAY_ONLY}" ] || '
    f'{{ echo "Missing landing file: $L/{LANDING_WEEKDAY_ONLY}"; missing=1; }}; fi; '
    '[ "$missing" -eq 0 ] && echo "All landing files present for {{ ds }}"; exit "$missing"'
)

GOLD_MARTS = [
    "gold_project_profitability",
    "gold_department_finance",
    "gold_client_engagement",
    "gold_hr_enps_analytics",
    "gold_employee_churn_features",
]
# The Streamlit app reads Gold through DuckDB `delta_scan` on every page load, so there is
# no cache to rebuild: this task only verifies every mart is a readable Delta table.
CHECK_REPORTING_TABLES = (
    'G="${LAKEHOUSE_ROOT:-/opt/workspace/lakehouse}/gold"; missing=0; '
    f"for t in {' '.join(GOLD_MARTS)}; do "
    '[ -d "$G/$t/_delta_log" ] || { echo "Gold mart not readable: $G/$t"; missing=1; }; done; '
    '[ "$missing" -eq 0 ] && echo "All 5 Gold marts ready for reporting"; exit "$missing"'
)


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Daily Medallion Lakehouse pipeline: landing -> Bronze -> Silver -> Gold",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    # Last day of landing data (200 development days + 70-day holdout). Without it the
    # @daily schedule keeps creating runs for dates that have no files and fail.
    end_date=datetime(2026, 9, 27),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    sense_landing_files = BashOperator(
        task_id="sense_landing_files",
        bash_command=SENSE_LANDING_FILES,
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        ingest_clients = BashOperator(
            task_id="ingest_clients",
            bash_command=(
                SPARK_SUBMIT
                + '/opt/workspace/spark_jobs/bronze/ingest_clients.py --batch-date "{{ ds }}"'
            ),
        )
        # Full-load reference data (projects, survey_questions): whole snapshot overwrite.
        ingest_reference = BashOperator(
            task_id="ingest_reference",
            bash_command=(
                SPARK_SUBMIT
                + '/opt/workspace/spark_jobs/bronze/ingest_reference.py --batch-date "{{ ds }}"'
            ),
        )
        # Daily batches below: each replaces only its own `_batch_date` partition.
        ingest_hr = BashOperator(
            task_id="ingest_hr",
            bash_command=(
                SPARK_SUBMIT
                + '/opt/workspace/spark_jobs/bronze/ingest_hr.py --batch-date "{{ ds }}"'
            ),
        )
        # fx_rates has no file on weekends; the job skips it instead of failing.
        ingest_finance = BashOperator(
            task_id="ingest_finance",
            bash_command=(
                SPARK_SUBMIT
                + '/opt/workspace/spark_jobs/bronze/ingest_finance.py --batch-date "{{ ds }}"'
            ),
        )
        # employee_surveys only arrives on survey wave days; other days are skipped.
        ingest_crm_surveys = BashOperator(
            task_id="ingest_crm_surveys",
            bash_command=(
                SPARK_SUBMIT
                + '/opt/workspace/spark_jobs/bronze/ingest_crm_surveys.py --batch-date "{{ ds }}"'
            ),
        )

    # Non-empty daily partitions (fx_rates: weekdays only), non-empty full loads, metadata.
    dq_bronze_gate = BashOperator(
        task_id="dq_bronze_gate",
        bash_command=SPARK_SUBMIT
        + "/opt/workspace/spark_jobs/bronze/dq_bronze_gate.py"
        + GATE_ARGS,
    )

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = BashOperator(
            task_id="transform_clients",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_clients.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Full rebuild of the project dimension (budget_eur cast, invalid rows quarantined).
        transform_projects = BashOperator(
            task_id="transform_projects",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_projects.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Full rebuild of the SCD2 history from all Bronze employee snapshots up to `ds`.
        transform_employees_scd2 = BashOperator(
            task_id="transform_employees_scd2",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_employees_scd2.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Full rebuild of the daily FX calendar (days without rates forward-filled).
        transform_fx_rates = BashOperator(
            task_id="transform_fx_rates",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_fx_rates.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )

        # Facts & Surveys (depend on conformed dimensions / FX rates); each replaces only
        # its own `_batch_date` partition in Silver and Silver quarantine.
        transform_timesheets = BashOperator(
            task_id="transform_timesheets",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_timesheets.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        transform_invoices_expenses = BashOperator(
            task_id="transform_invoices_expenses",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_invoices_expenses.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Broadcast join against silver_clients is the default (skew on VIP_CORP_001).
        transform_crm_events = BashOperator(
            task_id="transform_crm_events",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_crm_events.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Reads only Bronze (employee_surveys + survey_questions); no Silver dependency.
        transform_surveys = BashOperator(
            task_id="transform_surveys",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/silver/transform_surveys.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )

        # timesheets checks hours against the SCD2 history; invoices need projects (orphan
        # check) and FX (EUR conversion); crm_events joins silver_clients.
        transform_employees_scd2 >> transform_timesheets
        [transform_projects, transform_fx_rates] >> transform_invoices_expenses
        transform_clients >> transform_crm_events

    # SCD2 no-overlap, unique keys, zero NULL EUR, FX for the day, quarantine ratio (WARN).
    dq_silver_gate = BashOperator(
        task_id="dq_silver_gate",
        bash_command=SPARK_SUBMIT
        + "/opt/workspace/spark_jobs/silver/dq_silver_gate.py"
        + GATE_ARGS,
    )

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # The 5 marts are independent of each other, so they run in parallel. Each one
        # rebuilds its whole table from current Silver (full overwrite, `{{ ds }}` only
        # labels the DQ audit rows) and runs its own DQ checks before writing: a failed
        # ERROR check fails the task and leaves the previous mart in place.
        gold_project_profitability = BashOperator(
            task_id="gold_project_profitability",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/gold/build_project_profitability.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_department_finance = BashOperator(
            task_id="gold_department_finance",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/gold/build_department_finance.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_client_engagement = BashOperator(
            task_id="gold_client_engagement",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/gold/build_client_engagement.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_hr_enps_analytics = BashOperator(
            task_id="gold_hr_enps_analytics",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/gold/build_hr_enps_analytics.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_employee_churn_features = BashOperator(
            task_id="gold_employee_churn_features",
            bash_command=(
                SPARK_SUBMIT + "/opt/workspace/spark_jobs/gold/build_employee_churn_features.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )

    # Gold mart schemas, primary keys and KPI sanity bounds, across all 5 marts.
    dq_gold_gate = BashOperator(
        task_id="dq_gold_gate",
        bash_command=SPARK_SUBMIT + "/opt/workspace/spark_jobs/gold/dq_gold_gate.py" + GATE_ARGS,
    )

    refresh_reporting_layer = BashOperator(
        task_id="refresh_reporting_layer",
        bash_command=CHECK_REPORTING_TABLES,
    )

    (
        sense_landing_files
        >> bronze_ingest
        >> dq_bronze_gate
        >> silver_transform
        >> dq_silver_gate
        >> gold_marts
        >> dq_gold_gate
        >> refresh_reporting_layer
    )
