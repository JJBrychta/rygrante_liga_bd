"""Student Data Quality check skeletons.

TODO: Implement the full Bronze, Silver, and Gold DQ rule suite defined in
`docs/STUDENT_ASSIGNMENT.md` (Section 4.3) and `docs/SANITY_CHECKS.md`.
Each function should return a `DQCheckResult` from `dq.framework`.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame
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
    """TODO: Verify mandatory partitions contain >0 rows (accounting for weekend fx_rates)."""
    raise NotImplementedError("TODO: Implement check_non_empty_partition in dq/checks.py")


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
) -> DQCheckResult:
    """TODO: Verify no overlapping [valid_from, valid_to] intervals per emp_id."""
    raise NotImplementedError("TODO: Implement check_scd2_no_overlaps in dq/checks.py")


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
