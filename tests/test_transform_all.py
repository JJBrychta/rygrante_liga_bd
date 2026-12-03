"""Unit tests for the Silver transformation runner used by `make transform*`."""

from __future__ import annotations

import pytest

from spark_jobs.silver import transform_all


def test_parse_jobs_expands_groups_in_pipeline_order() -> None:
    assert transform_all.parse_jobs("all") == list(transform_all.JOBS)
    assert transform_all.parse_jobs("finance") == ["projects", "fx", "invoices-expenses"]
    assert transform_all.parse_jobs("crm") == ["clients", "crm-events"]
    assert transform_all.parse_jobs("timesheets, hr, clients") == [
        "clients",
        "employees",
        "timesheets",
    ]
    with pytest.raises(ValueError, match="Unknown"):
        transform_all.parse_jobs("finance,payroll")


def test_transform_runs_once_jobs_first_then_daily_jobs_day_by_day(monkeypatch) -> None:
    calls: list[tuple[str, str]] = []

    def recorder(name: str):
        return lambda spark, batch_date, lakehouse_root: calls.append((name, batch_date))

    fake_jobs = {
        "projects": (False, recorder("projects")),
        "fx": (False, recorder("fx")),
        "employees": (True, recorder("employees")),
        "timesheets": (True, recorder("timesheets")),
    }
    monkeypatch.setattr(transform_all, "JOBS", fake_jobs)

    transform_all.transform(None, list(fake_jobs), ["2026-01-01", "2026-01-02"])

    assert calls == [
        ("projects", "2026-01-02"),  # once, stamped with the last date
        ("fx", "2026-01-02"),
        ("employees", "2026-01-01"),  # then day by day, dependencies first
        ("timesheets", "2026-01-01"),
        ("employees", "2026-01-02"),
        ("timesheets", "2026-01-02"),
    ]


def test_transform_with_only_once_jobs_runs_them_once(monkeypatch) -> None:
    calls: list[tuple[str, str]] = []
    fake_jobs = {"fx": (False, lambda spark, d, root: calls.append(("fx", d)))}
    monkeypatch.setattr(transform_all, "JOBS", fake_jobs)

    transform_all.transform(None, ["fx"], ["2026-01-01", "2026-01-02", "2026-01-03"])

    assert calls == [("fx", "2026-01-03")]
