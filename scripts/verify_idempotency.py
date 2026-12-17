"""Compare active Delta row counts across two runs of a single batch."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.bronze import ingest_all
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold import gold_all
from spark_jobs.silver import transform_all

# A missing table must never pass as an empty table, even if absent on both runs.
EXPECTED = {
    "bronze": (
        "clients projects survey_questions employees timesheets fx_rates invoices "
        "expenses crm_events employee_surveys"
    ),
    "silver": (
        "silver_clients silver_projects silver_employees_scd2 silver_timesheets "
        "silver_fx_rates_daily silver_invoices silver_expenses silver_crm_events "
        "silver_survey_responses silver_survey_answers"
    ),
    "silver_quarantine": (
        "clients projects employees timesheets fx_rates invoices expenses crm_events "
        "survey_responses survey_answers"
    ),
    "gold": (
        "gold_project_profitability gold_department_finance gold_client_engagement "
        "gold_hr_enps_analytics gold_employee_churn_features"
    ),
    "dq": "dq_audit_results",
}
REQUIRED = {f"{layer}/{name}" for layer, names in EXPECTED.items() for name in names.split()}


def snapshot(spark: SparkSession, root: Path) -> dict[str, int]:
    """Read current Delta snapshots, excluding obsolete files left by overwrites."""
    counts = {}
    for layer in EXPECTED:
        for log in sorted((root / layer).glob("*/_delta_log")):
            table = log.parent
            counts[table.relative_to(root).as_posix()] = (
                spark.read.format("delta").load(str(table)).count()
            )
    return counts


def compare(first: dict[str, int], second: dict[str, int]) -> bool:
    """Print every table and fail on missing, added, removed or changed counts."""
    print(f"{'Table':48} {'First':>12} {'Replay':>12} {'Change':>12}")
    passed = True
    for table in sorted(REQUIRED | first.keys() | second.keys()):
        before, after = first.get(table), second.get(table)
        if before is None or after is None:
            change = "MISSING" if before == after else ("ADDED" if before is None else "REMOVED")
            passed = False
        else:
            change = f"{after - before:+d}" if before != after else "0"
            passed &= before == after
        print(f"{table:48} {first.get(table, '-'):>12} {second.get(table, '-'):>12} {change:>12}")
    return passed


def run_layers(spark: SparkSession, root: Path, dates: list[str]) -> None:
    """Run the same Bronze and Silver jobs as the all-jobs Makefile targets."""
    ingest_all.ingest(spark, ingest_all.parse_jobs("all"), dates, lakehouse_root=str(root))
    transform_all.transform(spark, transform_all.parse_jobs("all"), dates, str(root))


def verify(spark: SparkSession, root: Path, batch_date: str) -> bool:
    """Keep the first snapshot on disk even if the second pipeline run aborts."""
    report = root / f"replay-{batch_date}.json"
    results = {"batch_date": batch_date, "status": "incomplete"}

    def save() -> None:
        report.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    save()
    for phase in ("first", "replay"):
        print(f"[{phase}] batch_date={batch_date}")
        run_layers(spark, root, [batch_date])
        gold_all.build(spark, gold_all.parse_jobs("all"), batch_date, str(root))
        results[phase] = snapshot(spark, root)
        save()

    passed = compare(results["first"], results["replay"])
    results["status"] = "passed" if passed else "failed"
    save()
    print(f"{batch_date}: {results['status']} ({report})")
    return passed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", type=date.fromisoformat, nargs="+", required=True)
    parser.add_argument(
        "--seed-through",
        type=date.fromisoformat,
        help="Backfill Bronze and Silver once from 2026-01-01 through this day before replay.",
    )
    args = parser.parse_args()
    base = get_lakehouse_root()
    if "://" in base:
        parser.error("Use a shared filesystem path for LAKEHOUSE_ROOT (Docker Compose default).")
    root = Path(base).resolve() / "_replay"
    root.mkdir(parents=True, exist_ok=True)
    if not args.seed_through and not (root / "silver/silver_survey_answers/_delta_log").is_dir():
        parser.error("First run needs --seed-through 2026-01-09 for survey and weekday FX data.")

    spark = get_spark_session("verify-idempotency")
    try:
        if args.seed_through:
            dates = ingest_all.date_range("2026-01-01", args.seed_through.isoformat())
            run_layers(spark, root, dates)
        passed = True
        for day in args.batch_date:
            if not verify(spark, root, day.isoformat()):
                passed = False
        return 0 if passed else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
