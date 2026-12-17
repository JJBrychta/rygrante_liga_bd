"""Parameterized daily Medallion Lakehouse DAG skeleton.

Wired: all 5 Bronze ingest tasks (`clients`, `reference`, `hr`, `finance`, `crm_surveys`)
all 8 Silver transforms in dependency order, and the 5 Gold marts in parallel.
Still `EmptyOperator` TODO placeholders matching the dependency graph in
`docs/STUDENT_ASSIGNMENT.md` (Section 4.4): the Bronze/Silver/Gold DQ gate tasks and
the reporting refresh.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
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


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Parameterized daily Medallion Lakehouse pipeline (starter scaffold)",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    # TODO (Student Deliverable): Extend landing file checks to validate daily batch
    # partitions for `employees`, `timesheets`, `invoices`, `expenses`, `crm_events`,
    # and weekday-only `fx_rates` (skipping Saturdays/Sundays).
    sense_landing_files = BashOperator(
        task_id="sense_landing_files",
        bash_command=(
            'test -f "${LANDING_ROOT:-/opt/workspace/data/landing}/clients/clients.csv" '
            '|| { echo "Missing clients.csv in LANDING_ROOT"; exit 1; }'
        ),
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        ingest_clients = BashOperator(
            task_id="ingest_clients",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                '/opt/workspace/spark_jobs/bronze/ingest_clients.py --batch-date "{{ ds }}"'
            ),
        )
        # Full-load reference data (projects, survey_questions): whole snapshot overwrite.
        ingest_reference = BashOperator(
            task_id="ingest_reference",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                '/opt/workspace/spark_jobs/bronze/ingest_reference.py --batch-date "{{ ds }}"'
            ),
        )
        # Daily batches below: each replaces only its own `_batch_date` partition.
        ingest_hr = BashOperator(
            task_id="ingest_hr",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                '/opt/workspace/spark_jobs/bronze/ingest_hr.py --batch-date "{{ ds }}"'
            ),
        )
        # fx_rates has no file on weekends; the job skips it instead of failing.
        ingest_finance = BashOperator(
            task_id="ingest_finance",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                '/opt/workspace/spark_jobs/bronze/ingest_finance.py --batch-date "{{ ds }}"'
            ),
        )
        # employee_surveys only arrives on survey wave days; other days are skipped.
        ingest_crm_surveys = BashOperator(
            task_id="ingest_crm_surveys",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                '/opt/workspace/spark_jobs/bronze/ingest_crm_surveys.py --batch-date "{{ ds }}"'
            ),
        )

    # TODO: Wire Bronze DQ gate validating mandatory daily partitions & row counts.
    dq_bronze_gate = EmptyOperator(task_id="dq_bronze_gate")

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = BashOperator(
            task_id="transform_clients",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_clients.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Full rebuild of the project dimension (budget_eur cast, invalid rows quarantined).
        transform_projects = BashOperator(
            task_id="transform_projects",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_projects.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Full rebuild of the SCD2 history from all Bronze employee snapshots up to `ds`.
        transform_employees_scd2 = BashOperator(
            task_id="transform_employees_scd2",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_employees_scd2.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Full rebuild of the daily FX calendar (days without rates forward-filled).
        transform_fx_rates = BashOperator(
            task_id="transform_fx_rates",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_fx_rates.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )

        # Facts & Surveys (depend on conformed dimensions / FX rates); each replaces only
        # its own `_batch_date` partition in Silver and Silver quarantine.
        transform_timesheets = BashOperator(
            task_id="transform_timesheets",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_timesheets.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        transform_invoices_expenses = BashOperator(
            task_id="transform_invoices_expenses",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_invoices_expenses.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Broadcast join against silver_clients is the default (skew on VIP_CORP_001).
        transform_crm_events = BashOperator(
            task_id="transform_crm_events",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_crm_events.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        # Reads only Bronze (employee_surveys + survey_questions); no Silver dependency.
        transform_surveys = BashOperator(
            task_id="transform_surveys",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/silver/transform_surveys.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )

        # timesheets checks hours against the SCD2 history; invoices need projects (orphan
        # check) and FX (EUR conversion); crm_events joins silver_clients.
        transform_employees_scd2 >> transform_timesheets
        [transform_projects, transform_fx_rates] >> transform_invoices_expenses
        transform_clients >> transform_crm_events

    # TODO: Wire Silver DQ gate (SCD2 no-overlap, zero NULL EUR amounts, quarantine warn ratio).
    dq_silver_gate = EmptyOperator(task_id="dq_silver_gate")

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # The 5 marts are independent of each other, so they run in parallel. Each one
        # rebuilds its whole table from current Silver (full overwrite, `{{ ds }}` only
        # labels the DQ audit rows) and runs its own DQ checks before writing: a failed
        # ERROR check fails the task and leaves the previous mart in place.
        gold_project_profitability = BashOperator(
            task_id="gold_project_profitability",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_project_profitability.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_department_finance = BashOperator(
            task_id="gold_department_finance",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_department_finance.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_client_engagement = BashOperator(
            task_id="gold_client_engagement",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_client_engagement.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_hr_enps_analytics = BashOperator(
            task_id="gold_hr_enps_analytics",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_hr_enps_analytics.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )
        gold_employee_churn_features = BashOperator(
            task_id="gold_employee_churn_features",
            bash_command=(
                'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
                "/opt/workspace/spark_jobs/gold/build_employee_churn_features.py "
                '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
            ),
        )

    # TODO: Wire Gold DQ gate validating Gold mart schemas, primary keys & KPI sanity bounds.
    dq_gold_gate = EmptyOperator(task_id="dq_gold_gate")

    # TODO: Implement reporting cache/view refresh or verification check if applicable.
    refresh_reporting_layer = EmptyOperator(task_id="refresh_reporting_layer")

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
