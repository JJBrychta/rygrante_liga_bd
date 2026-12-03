"""Unit tests for the reusable DQ checks in `dq/checks.py`."""

from __future__ import annotations

from datetime import date

import pytest

from dq.checks import check_non_empty_partition, check_scd2_no_overlaps

SCOPE = {"run_id": "test", "layer": "bronze", "table_name": "t"}
WEDNESDAY, SATURDAY = "2026-01-07", "2026-01-10"


def _daily_table(spark, *days: str):
    """A tiny daily table with one row per given `_batch_date`."""
    rows = [(f"id-{i}", date.fromisoformat(day)) for i, day in enumerate(days)]
    return spark.createDataFrame(rows, "id string, _batch_date date")


def _history(spark, rows: list[tuple[str, str, str | None]]):
    """SCD2 versions as (emp_id, valid_from, valid_to or None for open-ended)."""
    typed = [
        (emp, date.fromisoformat(start), date.fromisoformat(end) if end else None)
        for emp, start, end in rows
    ]
    return spark.createDataFrame(typed, "emp_id string, valid_from date, valid_to date")


# --- check_non_empty_partition ---------------------------------------------------------


def test_non_empty_partition_passes_and_counts_only_that_day(spark) -> None:
    table = _daily_table(spark, WEDNESDAY, WEDNESDAY, "2026-01-08")

    result = check_non_empty_partition(table, batch_date=WEDNESDAY, **SCOPE)

    assert (result.status, result.failed_count, result.total_count) == ("PASS", 0, 2)
    assert result.check_name == "non_empty_partition"


def test_non_empty_partition_fails_on_empty_weekday(spark) -> None:
    table = _daily_table(spark, "2026-01-06")  # Tuesday only, Wednesday missing

    result = check_non_empty_partition(
        table, batch_date=WEDNESDAY, allow_weekends_empty=True, **SCOPE
    )

    assert (result.status, result.failed_count, result.total_count) == ("FAIL", 1, 0)


@pytest.mark.parametrize(
    ("allow_weekends_empty", "expected"),
    [(True, "PASS"), (False, "FAIL")],  # fx_rates allows it; mandatory daily tables don't
)
def test_non_empty_partition_weekend_rule(spark, allow_weekends_empty, expected) -> None:
    table = _daily_table(spark, "2026-01-09")  # Friday only

    result = check_non_empty_partition(
        table, batch_date=SATURDAY, allow_weekends_empty=allow_weekends_empty, **SCOPE
    )

    assert result.status == expected


def test_non_empty_partition_warn_severity_only_warns(spark) -> None:
    table = _daily_table(spark, "2026-01-06")

    result = check_non_empty_partition(table, batch_date=WEDNESDAY, severity="WARN", **SCOPE)

    assert (result.status, result.severity) == ("WARN", "WARN")


# --- check_scd2_no_overlaps -------------------------------------------------------------


def test_scd2_clean_history_with_touching_intervals_passes(spark) -> None:
    history = _history(
        spark,
        [
            ("E1", "2026-01-01", "2026-01-10"),  # ends the day the next version starts
            ("E1", "2026-01-10", "2026-01-20"),
            ("E1", "2026-01-20", None),  # current version, open-ended
            ("E2", "2026-01-01", None),
        ],
    )

    result = check_scd2_no_overlaps(history, batch_date="2026-01-20", run_id="test")

    assert (result.status, result.failed_count, result.total_count) == ("PASS", 0, 4)
    assert (result.check_name, result.table_name) == ("scd2_no_overlaps", "silver_employees_scd2")


def test_scd2_version_ending_after_next_start_fails(spark) -> None:
    history = _history(
        spark,
        [
            ("E1", "2026-01-01", "2026-01-15"),  # still valid when the next one starts
            ("E1", "2026-01-10", None),
        ],
    )

    result = check_scd2_no_overlaps(history, batch_date="2026-01-20", run_id="test")

    assert (result.status, result.failed_count) == ("FAIL", 1)


def test_scd2_open_version_that_is_not_last_fails(spark) -> None:
    history = _history(
        spark,
        [
            ("E1", "2026-01-01", None),  # open-ended, but a newer version exists
            ("E1", "2026-01-10", None),
        ],
    )

    result = check_scd2_no_overlaps(history, batch_date="2026-01-20", run_id="test")

    assert (result.status, result.failed_count) == ("FAIL", 1)


def test_scd2_employees_are_checked_independently(spark) -> None:
    history = _history(
        spark,
        [
            ("E1", "2026-01-01", "2026-01-10"),  # E1's version ends before E2's starts...
            ("E2", "2026-01-05", None),  # ...different employee, so never an overlap
            ("E3", "2026-01-01", "2026-01-12"),  # E3 really overlaps
            ("E3", "2026-01-11", None),
        ],
    )

    result = check_scd2_no_overlaps(history, batch_date="2026-01-20", run_id="test")

    assert (result.status, result.failed_count, result.total_count) == ("FAIL", 1, 4)
