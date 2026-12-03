"""Run Silver transformations for one day or a date range in a single Spark session.

Starting Spark once and looping inside it is much faster than one `spark-submit` per
job per day. Used by the `make transform*` targets for local runs and backfills;
Airflow still runs each job on its own for one `batch_date`.

Examples (inside the spark-master container):
    spark-submit spark_jobs/silver/transform_all.py --from 2026-01-05 --to 2026-01-05
    spark-submit spark_jobs/silver/transform_all.py --from 2026-01-01 --to 2026-01-14 \
        --jobs finance

Order:
1. "once" jobs run a single time, stamped with the last date of the range: full-load
   dimensions (`clients`, `projects`) and the FX table, which is rebuilt in full.
   Forward-fill only looks backwards, so building FX up to the last date gives every
   earlier day the same rates a day-by-day run would.
2. Daily jobs then run day by day, and within each day in dependency order
   (`employees` before `timesheets`, which checks hours against the SCD2 history;
   `crm-events` after `clients`, which it joins).
   This is the same order the daily pipeline produces, so results match.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from datetime import date, timedelta

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver import (
    transform_crm_events,
    transform_employees_scd2,
    transform_fx_rates,
    transform_invoices_expenses,
    transform_projects,
    transform_surveys,
    transform_timesheets,
)
from spark_jobs.silver.transform_clients import transform_clients

# job name -> (is it a daily job?, function(spark, batch_date, lakehouse_root)), in
# pipeline order. `crm-events` needs `silver_clients`, which runs once before all days.
JOBS: dict[str, tuple[bool, Callable[..., object]]] = {
    "clients": (False, transform_clients),
    "projects": (False, transform_projects.run),
    "fx": (False, transform_fx_rates.run),
    "employees": (True, transform_employees_scd2.run),
    "timesheets": (True, transform_timesheets.run),
    "surveys": (True, transform_surveys.run),
    "crm-events": (True, transform_crm_events.run),
    "invoices-expenses": (True, transform_invoices_expenses.run),
}

# Shortcuts for a whole domain, including the tables it depends on.
GROUPS: dict[str, list[str]] = {
    "finance": ["projects", "fx", "invoices-expenses"],
    "hr": ["employees", "timesheets"],
    "crm": ["clients", "crm-events"],
}


def date_range(start: str, end: str) -> list[str]:
    """Return every date from `start` to `end` inclusive as `YYYY-MM-DD` strings."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if last < first:
        raise ValueError(f"--to ({end}) is before --from ({start})")
    return [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]


def parse_jobs(value: str) -> list[str]:
    """Turn `finance,surveys` (jobs and/or groups, or `all`) into jobs in pipeline order."""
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


def transform(
    spark: SparkSession,
    jobs: list[str],
    dates: list[str],
    lakehouse_root: str | None = None,
) -> None:
    """Run "once" jobs for the last date, then every daily job day by day."""
    started = time.monotonic()
    once_jobs = [name for name in jobs if not JOBS[name][0]]
    daily_jobs = [name for name in jobs if JOBS[name][0]]

    for name in once_jobs:
        job_started = time.monotonic()
        print(f"[transform] {name} batch_date={dates[-1]}")
        JOBS[name][1](spark, dates[-1], lakehouse_root)
        print(f"[transform] {name} done in {time.monotonic() - job_started:.0f}s")

    for batch_date in dates if daily_jobs else []:
        day_started = time.monotonic()
        for name in daily_jobs:
            print(f"[transform] {name} batch_date={batch_date}")
            JOBS[name][1](spark, batch_date, lakehouse_root)
        print(f"[transform] {batch_date} done in {time.monotonic() - day_started:.0f}s")

    print(
        f"[transform] finished {', '.join(jobs)} for {dates[0]}..{dates[-1]} "
        f"in {time.monotonic() - started:.0f}s"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Silver transformations for a date range.")
    parser.add_argument("--from", dest="start", required=True, help="First date (YYYY-MM-DD).")
    parser.add_argument("--to", dest="end", required=True, help="Last date (YYYY-MM-DD).")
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
    batch_dates = date_range(args.start, args.end)
    # Course-sized Delta logs are tiny: 2 snapshot partitions instead of Delta's default 50
    # avoids dozens of empty tasks on every read/write. Results are unchanged.
    spark = get_spark_session(
        "silver-transform-all", extra_conf={"spark.databricks.delta.snapshotPartitions": "2"}
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        transform(spark, selected_jobs, batch_dates, args.lakehouse_root)
    finally:
        spark.stop()
