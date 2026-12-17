"""Build all Gold marts in a single Spark session (used by `make gold*`).

Each Gold job rebuilds its whole table from the current Silver tables, so there is no date
loop: run it once after `make transform`, with `--batch-date` set to the last processed day
(it only labels the DQ audit rows). Airflow still runs each job as its own task.

Example (inside the spark-master container):
    spark-submit spark_jobs/gold/gold_all.py --batch-date 2026-01-14 --jobs finance
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_project_profitability,
)

# job name -> function(spark, batch_date, lakehouse_root)
JOBS: dict[str, Callable[..., object]] = {
    "project-profitability": build_project_profitability.run,
    "department-finance": build_department_finance.run,
    "client-engagement": build_client_engagement.run,
    "hr-enps": build_hr_enps_analytics.run,
    "churn-features": build_employee_churn_features.run,
}

# Shortcuts for a whole domain.
GROUPS: dict[str, list[str]] = {
    "finance": ["project-profitability", "department-finance"],
    "hr": ["hr-enps", "churn-features"],
    "crm": ["client-engagement"],
}


def parse_jobs(value: str) -> list[str]:
    """Turn `finance,crm` (jobs and/or groups, or `all`) into jobs in a fixed order."""
    if value.strip() == "all":
        return list(JOBS)
    requested: set[str] = set()
    for name in (part.strip() for part in value.split(",") if part.strip()):
        if name in GROUPS:
            requested.update(GROUPS[name])
        elif name in JOBS:
            requested.add(name)
        else:
            choices = ", ".join([*JOBS, *GROUPS, "all"])
            raise ValueError(f"Unknown job {name!r}. Choose from: {choices}")
    return [name for name in JOBS if name in requested]


def build(
    spark: SparkSession, jobs: list[str], batch_date: str, lakehouse_root: str | None = None
) -> None:
    started = time.monotonic()
    for name in jobs:
        job_started = time.monotonic()
        print(f"[gold] {name} batch_date={batch_date}")
        JOBS[name](spark, batch_date, lakehouse_root)
        print(f"[gold] {name} done in {time.monotonic() - job_started:.0f}s")
    print(f"[gold] finished {', '.join(jobs)} in {time.monotonic() - started:.0f}s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build Gold marts.")
    parser.add_argument("--batch-date", required=True, help="Last processed day (YYYY-MM-DD).")
    parser.add_argument(
        "--jobs",
        default="all",
        help=f"Comma-separated jobs or groups: {', '.join([*JOBS, *GROUPS])} (default: all).",
    )
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    selected_jobs = parse_jobs(args.jobs)
    spark = get_spark_session(
        "gold-build-all", extra_conf={"spark.databricks.delta.snapshotPartitions": "2"}
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        build(spark, selected_jobs, args.batch_date, args.lakehouse_root)
    finally:
        spark.stop()
