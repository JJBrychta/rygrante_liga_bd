"""Reusable Data Quality checks (`docs/STUDENT_ASSIGNMENT.md` section 4.3).

Each function returns a `DQCheckResult` from `dq.framework`: PASS when the rule holds,
otherwise FAIL (severity ERROR, stops the pipeline via `enforce_dq_gate`) or WARN
(severity WARN, only logged). Persist results with `write_audit_results`.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, _parse_batch_date


def _result(
    check_name: str,
    failed: bool,
    failed_count: int,
    total_count: int,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str,
) -> DQCheckResult:
    """Build a DQCheckResult: PASS, or WARN/FAIL depending on the check's severity."""
    if not failed:
        status = "PASS"
    elif severity.upper() == "WARN":
        status = "WARN"
    else:
        status = "FAIL"
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity.upper(),
        status=status,
        failed_count=int(failed_count),
        total_count=int(total_count),
        checked_at=datetime.now(timezone.utc),
    )


def check_unique_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify uniqueness of primary/composite keys (e.g. `(emp_id, valid_from)`).

    `failed_count` is the number of rows beyond the first one for each duplicated key.
    """
    total_count = df.count()
    duplicate_rows = total_count - df.select(*key_columns).distinct().count()
    return _result(
        f"unique_{'_'.join(key_columns)}",
        duplicate_rows > 0,
        duplicate_rows,
        total_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_non_empty_partition(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    allow_weekends_empty: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify the `batch_date` partition of a daily table has at least one row.

    `df` is the whole table (with a `_batch_date` column). Bronze skips a missing landing
    file without failing, so without this check a missing daily drop would silently show
    up as "no data" downstream. With `allow_weekends_empty=True` an empty Saturday/Sunday
    passes (fx_rates is delivered on weekdays only).

    `total_count` is the number of rows in the partition; `failed_count` is 1 when the
    partition is empty and that is not allowed, otherwise 0.
    """
    day = _parse_batch_date(batch_date)
    row_count = df.filter(F.col("_batch_date") == F.lit(day)).count()
    empty_allowed = allow_weekends_empty and day.weekday() >= 5  # 5 = Saturday, 6 = Sunday
    failed = row_count == 0 and not empty_allowed
    return _result(
        "non_empty_partition",
        failed,
        int(failed),
        row_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify no employee has two SCD2 versions valid at the same time.

    Intervals are half-open `[valid_from, valid_to)`: a version ends on the day the next
    one starts, so `valid_to == next valid_from` is fine. A version overlaps its successor
    when its `valid_to` is later than the next `valid_from`, or when it is open-ended
    (`valid_to IS NULL`) but is not the last version. An overlap would make a point-in-time
    join (timesheet `work_date` -> hourly rate) match two versions and double-count cost.

    `failed_count` is the number of overlapping versions; `total_count` all versions.
    """
    timeline = Window.partitionBy("emp_id").orderBy("valid_from")
    next_start = F.lead("valid_from").over(timeline)
    overlaps = next_start.isNotNull() & (
        F.col("valid_to").isNull() | (F.col("valid_to") > next_start)
    )
    stats = (
        df.select(overlaps.alias("_overlaps"))
        .agg(
            F.count("*").alias("total"),
            F.count(F.when(F.col("_overlaps"), 1)).alias("failed"),
        )
        .first()
    )
    return _result(
        "scd2_no_overlaps",
        stats["failed"] > 0,
        stats["failed"],
        stats["total"],
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_zero_null_eur(
    df: DataFrame,
    eur_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify zero NULL EUR amounts after FX conversion (invoices & expenses)."""
    total_count = df.count()
    null_count = df.filter(F.col(eur_column).isNull()).count()
    return _result(
        f"zero_null_{eur_column}",
        null_count > 0,
        null_count,
        total_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Emit WARN when quarantined_count / (valid_count + quarantined_count) > max_ratio."""
    total_count = valid_count + quarantined_count
    ratio = quarantined_count / total_count if total_count else 0.0
    return _result(
        "quarantine_ratio",
        ratio > max_ratio,
        quarantined_count,
        total_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_duplicate_rate(
    raw_count: int,
    deduplicated_count: int,
    *,
    max_ratio: float = 0.0,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Log how many raw rows were removed as duplicates; WARN above `max_ratio`."""
    removed = raw_count - deduplicated_count
    ratio = removed / raw_count if raw_count else 0.0
    return _result(
        "duplicate_rate",
        ratio > max_ratio,
        removed,
        raw_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_in_range(
    df: DataFrame,
    column_name: str,
    low: float,
    high: float,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify every non-NULL value of `column_name` lies within `[low, high]` (KPI sanity bound)."""
    stats = df.agg(
        F.count("*").alias("total"),
        F.count(F.when(~F.col(column_name).between(low, high), 1)).alias("failed"),
    ).first()
    return _result(
        f"in_range_{column_name}",
        stats["failed"] > 0,
        stats["failed"],
        stats["total"],
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_reconciliation(
    expected_total: float,
    actual_total: float,
    *,
    check_name: str,
    tolerance: float = 0.01,
    run_id: str,
    batch_date: str | date,
    layer: str = "gold",
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify an aggregate total matches its source (e.g. Gold revenue = Silver invoices, in EUR).

    `failed_count` is 1 when the absolute difference exceeds `tolerance`, otherwise 0.
    """
    failed = abs((expected_total or 0.0) - (actual_total or 0.0)) > tolerance
    return _result(
        check_name,
        failed,
        int(failed),
        1,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_required_columns(
    df: DataFrame,
    required_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify the table still has every column downstream readers depend on (schema check).

    `failed_count` is the number of missing columns; `total_count` the number required.
    Extra columns are allowed.
    """
    missing = [column for column in required_columns if column not in df.columns]
    return _result(
        "required_columns",
        bool(missing),
        len(missing),
        len(required_columns),
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_min_row_count(
    df: DataFrame,
    *,
    min_rows: int = 1,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify a whole table has at least `min_rows` rows (e.g. a full-load or Gold table).

    `total_count` is the row count; `failed_count` is 1 when it is below `min_rows`.
    """
    row_count = df.count()
    failed = row_count < min_rows
    return _result(
        f"min_row_count_{min_rows}",
        failed,
        int(failed),
        row_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )
