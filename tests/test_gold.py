"""Unit tests for the 5 Gold marts and the `gold_all` runner, on tiny hand-made Silver tables."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_project_profitability,
    gold_all,
)

D = date.fromisoformat
EMP_SCHEMA = (
    "emp_id string, department string, seniority_level string, work_mode string, "
    "hourly_rate_eur double, hire_date date, last_promotion_date date, distance_km double, "
    "manager_id string, is_active boolean, termination_date date, churn_type string, "
    "snapshot_date date, valid_from date, valid_to date"
)


def _emp(
    emp_id,
    dept,
    rate,
    valid_from,
    valid_to=None,
    *,
    level="Mid",
    mode="Remote",
    active=True,
    terminated=None,
    churn=None,
    hired="2024-01-01",
):
    return (
        emp_id,
        dept,
        level,
        mode,
        rate,
        D(hired),
        None,
        10.0,
        "MGR_1",
        active,
        D(terminated) if terminated else None,
        churn,
        D(valid_from),
        D(valid_from),
        D(valid_to) if valid_to else None,
    )


def _silver(spark, lakehouse: Path, table: str, rows: list, schema: str) -> None:
    path = join_path(str(lakehouse), "silver", table)
    spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite").save(path)


def _gold(spark, lakehouse: Path, table: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), "gold", table))


def _timesheets(spark, lakehouse: Path, rows: list) -> None:
    rows = [(f"TS-{i}", emp, prj, D(day), hours) for i, (emp, prj, day, hours) in enumerate(rows)]
    _silver(
        spark,
        lakehouse,
        "silver_timesheets",
        rows,
        "ts_id string, emp_id string, project_id string, work_date date, hours double",
    )


# --- gold_project_profitability ---------------------------------------------------------


def _profitability_inputs(spark, lakehouse: Path, invoices: list) -> None:
    _silver(
        spark,
        lakehouse,
        "silver_invoices",
        [(f"INV-{i}", prj, amt, eur, D(day)) for i, (prj, amt, eur, day) in enumerate(invoices)],
        "inv_id string, project_id string, amount double, amount_eur double, issued_date date",
    )
    _silver(
        spark,
        lakehouse,
        "silver_projects",
        [("PRJ_1", "CLI_1", 1000.0, "Active"), ("PRJ_2", "CLI_2", 0.0, "Planned")],
        "project_id string, client_id string, budget_eur double, status string",
    )
    # E1's rate rises from 50 to 60 on 2026-01-10 (half-open SCD2 intervals).
    _silver(
        spark,
        lakehouse,
        "silver_employees_scd2",
        [
            _emp("E1", "Data", 50.0, "2026-01-01", "2026-01-10"),
            _emp("E1", "Data", 60.0, "2026-01-10"),
        ],
        EMP_SCHEMA,
    )
    _timesheets(
        spark,
        lakehouse,
        [
            ("E1", "PRJ_1", "2026-01-09", 8.0),  # old rate: 400
            ("E1", "PRJ_1", "2026-01-10", 8.0),  # new rate: 480
            ("E1", "PRJ_1", "2026-02-02", 5.0),  # February: 300
        ],
    )


def test_project_profitability_point_in_time_cost_margin_and_budget(spark, tmp_path: Path) -> None:
    _profitability_inputs(
        spark,
        tmp_path,
        [
            ("PRJ_1", 1000.0, 1000.0, "2026-01-05"),
            ("PRJ_1", -100.0, -100.0, "2026-01-20"),  # credit note
            ("PRJ_2", 200.0, 200.0, "2026-01-07"),  # revenue, no hours
        ],
    )

    build_project_profitability.run(spark, "2026-02-02", str(tmp_path))

    rows = {
        (r.project_id, r.year_month): r
        for r in _gold(spark, tmp_path, "gold_project_profitability").collect()
    }
    jan = rows[("PRJ_1", "2026-01")]
    assert (jan.invoiced_revenue_eur, jan.credit_notes_eur, jan.net_revenue_eur) == (
        1000.0,
        -100.0,
        900.0,
    )
    assert (jan.billable_hours, jan.labor_cost_eur) == (16.0, 880.0)  # 8 x 50 + 8 x 60
    assert jan.gross_margin_eur == 20.0 and jan.gross_margin_pct == pytest.approx(2.22)
    assert jan.budget_utilization_pct == 88.0  # 880 of 1000

    feb = rows[("PRJ_1", "2026-02")]  # labor only: no revenue, so margin % is NULL
    assert (feb.net_revenue_eur, feb.labor_cost_eur, feb.gross_margin_pct) == (0.0, 300.0, None)
    assert feb.budget_utilization_pct == 118.0  # cumulative 1180 of 1000: over budget

    assert rows[("PRJ_2", "2026-01")].budget_utilization_pct is None  # budget 0 -> NULL
    assert sum(r.net_revenue_eur for r in rows.values()) == 1100.0  # reconciles with Silver


def test_project_profitability_fails_gate_when_hours_cannot_be_priced(
    spark, tmp_path: Path
) -> None:
    _profitability_inputs(spark, tmp_path, [("PRJ_1", 10.0, 10.0, "2026-01-05")])
    _timesheets(spark, tmp_path, [("E_UNKNOWN", "PRJ_1", "2026-01-09", 8.0)])

    with pytest.raises(DQGateFailedError, match="not_null_hourly_rate_eur"):
        build_project_profitability.run(spark, "2026-01-09", str(tmp_path))


# --- gold_department_finance ------------------------------------------------------------


def test_department_finance_totals_headcount_and_utilization(spark, tmp_path: Path) -> None:
    _silver(
        spark,
        tmp_path,
        "silver_expenses",
        [
            ("Data", "Training", 100.0, D("2026-01-05")),
            ("Data", "Training", 50.5, D("2026-01-06")),
            ("Data", "Hardware", 20.0, D("2026-01-06")),
        ],
        "department string, category string, amount_eur double, expense_date date",
    )
    _silver(
        spark,
        tmp_path,
        "silver_employees_scd2",
        [
            _emp("E1", "Data", 50.0, "2026-01-05"),
            _emp("E2", "Data", 50.0, "2026-01-05"),
            _emp("E3", "Sales", 50.0, "2026-01-05"),
        ],
        EMP_SCHEMA,
    )
    # Mon + Tue = 2 working days; 2 Data employees -> capacity 2 x 2 x 8 = 32 h, 24 h booked.
    _timesheets(
        spark,
        tmp_path,
        [
            ("E1", "PRJ_1", "2026-01-05", 8.0),
            ("E1", "PRJ_1", "2026-01-06", 8.0),
            ("E2", "PRJ_1", "2026-01-05", 8.0),
            ("E3", "PRJ_1", "2026-01-06", 4.0),
        ],
    )

    build_department_finance.run(spark, "2026-01-06", str(tmp_path))

    rows = {r.category: r for r in _gold(spark, tmp_path, "gold_department_finance").collect()}
    assert (rows["Training"].total_expense_eur, rows["Training"].expense_count) == (150.5, 2)
    assert rows["Hardware"].total_expense_eur == 20.0
    assert (rows["Training"].headcount, rows["Training"].billable_hours) == (2, 24.0)
    assert rows["Training"].billable_utilization_pct == 75.0
    assert rows["Hardware"].billable_utilization_pct == 75.0  # department context repeats


# --- gold_client_engagement -------------------------------------------------------------


def test_client_engagement_metrics_per_event_type(spark, tmp_path: Path) -> None:
    rows = [
        ("VIP_CORP_001", "Enterprise", "api_call", D("2026-01-05"), 100, False, None),
        ("VIP_CORP_001", "Enterprise", "api_call", D("2026-01-05"), 300, False, None),
        ("VIP_CORP_001", "Enterprise", "support_ticket", D("2026-01-05"), None, True, None),
        ("VIP_CORP_001", "Enterprise", "support_ticket", D("2026-01-05"), None, False, None),
        ("CLI_2", "Gold", "contract_renewal", D("2026-01-05"), None, False, 1500.0),
        ("CLI_2", "Gold", "contract_renewal", D("2026-01-05"), None, False, -500.0),
    ]
    _silver(
        spark,
        tmp_path,
        "silver_crm_events",
        rows,
        "client_id string, client_tier string, event_type string, event_date date, "
        "api_latency_ms int, is_critical_ticket boolean, renewal_arr_delta_eur double",
    )

    build_client_engagement.run(spark, "2026-01-05", str(tmp_path))

    gold = {r.event_type: r for r in _gold(spark, tmp_path, "gold_client_engagement").collect()}
    assert (gold["api_call"].event_count, gold["api_call"].avg_api_latency_ms) == (2, 200.0)
    assert gold["support_ticket"].critical_ticket_count == 1
    assert gold["support_ticket"].avg_api_latency_ms is None
    assert gold["contract_renewal"].pipeline_arr_delta_eur == 1000.0


# --- gold_hr_enps_analytics -------------------------------------------------------------


def test_hr_enps_score_drivers_and_attrition(spark, tmp_path: Path) -> None:
    _silver(
        spark,
        tmp_path,
        "silver_employees_scd2",
        [_emp(f"E{i}", "Data", 50.0, "2026-01-01") for i in range(1, 5)]
        + [
            _emp("E5", "Data", 50.0, "2026-01-01", "2026-02-01"),  # leaves later (voluntary)
            _emp(
                "E5",
                "Data",
                50.0,
                "2026-02-01",
                active=False,
                terminated="2026-02-01",
                churn="voluntary",
            ),
        ],
        EMP_SCHEMA,
    )
    scores = {"E1": 10, "E2": 9, "E3": 7, "E4": 3}  # 2 promoters, 1 passive, 1 detractor
    _silver(
        spark,
        tmp_path,
        "silver_survey_responses",
        [(f"S-{e}", e, 1, D("2026-01-10"), s) for e, s in scores.items()],
        "survey_id string, emp_id string, survey_wave int, submitted_date date, enps_score int",
    )
    _silver(
        spark,
        tmp_path,
        "silver_survey_answers",
        [(f"S-{e}", e, 1, "Q02", s // 2) for e, s in scores.items()],
        "survey_id string, emp_id string, survey_wave int, question_id string, numeric_score int",
    )

    build_hr_enps_analytics.run(spark, "2026-02-01", str(tmp_path))

    row = _gold(spark, tmp_path, "gold_hr_enps_analytics").first()
    assert (row.respondent_count, row.promoters, row.passives, row.detractors) == (4, 2, 1, 1)
    assert row.enps_score == 25.0  # (2 - 1) / 4 x 100
    assert row.avg_q02_work_life_balance == 3.25  # (5 + 4 + 3 + 1) / 4
    assert row.avg_q10_recognition is None
    assert (row.headcount, row.voluntary_attrition_rate, row.involuntary_attrition_rate) == (
        5,
        20.0,
        0.0,
    )


# --- gold_employee_churn_features -------------------------------------------------------


def test_churn_features_are_point_in_time_with_quarter_label(spark, tmp_path: Path) -> None:
    _silver(
        spark,
        tmp_path,
        "silver_employees_scd2",
        [
            _emp("E1", "Data", 40.0, "2026-01-01", "2026-03-01"),
            _emp(
                "E1",
                "Data",
                40.0,
                "2026-03-01",
                active=False,
                terminated="2026-03-01",
                churn="voluntary",
            ),
            _emp("E2", "Data", 60.0, "2026-01-01", "2026-01-20"),
            _emp("E2", "Data", 99.0, "2026-01-20"),  # raise after the cut-off: must not leak
            _emp("E3", "Data", 50.0, "2026-01-01"),
            _emp("E4", "Data", 50.0, "2026-01-01", active=False, terminated="2026-01-02"),  # gone
        ],
        EMP_SCHEMA,
    )
    _timesheets(
        spark,
        tmp_path,
        [
            ("E1", "PRJ_1", "2026-01-09", 10.0),  # Friday
            ("E1", "PRJ_1", "2026-01-10", 6.0),  # Saturday
            ("E1", "PRJ_1", "2026-01-20", 12.0),  # after the cut-off: ignored
        ],
    )
    _silver(
        spark,
        tmp_path,
        "silver_survey_responses",
        [("S1", "E1", 1, D("2026-01-12"), 3)],
        "survey_id string, emp_id string, survey_wave int, submitted_date date, enps_score int",
    )
    _silver(
        spark,
        tmp_path,
        "silver_survey_answers",
        [("S1", "E1", 1, "Q05", 2)],
        "survey_id string, emp_id string, survey_wave int, question_id string, numeric_score int",
    )

    build_employee_churn_features.run(spark, "2026-07-19", str(tmp_path))

    rows = {r.emp_id: r for r in _gold(spark, tmp_path, "gold_employee_churn_features").collect()}
    assert set(rows) == {"E1", "E2", "E3"}  # E4 had already left on the cut-off date
    e1, e2 = rows["E1"], rows["E2"]
    assert e1.compa_ratio == 0.8 and e2.compa_ratio == 1.2  # vs peer median 50
    assert e2.hourly_rate_eur == 60.0  # the raise on 01-20 is in the future
    assert (e1.early_avg_daily_hours, e1.early_weekend_work_days) == (8.0, 1)
    assert (e1.wave1_enps_score, e1.wave1_q05) == (3, 2.0)
    assert rows["E3"].wave1_enps_score is None
    assert (e1.churned_within_quarter, e2.churned_within_quarter) == (1, 0)  # left 03-01


# --- gold_all runner --------------------------------------------------------------------


def test_gold_all_parses_jobs_and_groups() -> None:
    assert gold_all.parse_jobs("all") == list(gold_all.JOBS)
    assert gold_all.parse_jobs("hr, crm") == ["client-engagement", "hr-enps", "churn-features"]
    with pytest.raises(ValueError, match="Unknown"):
        gold_all.parse_jobs("payroll")


def test_gold_all_runs_each_selected_job_once(monkeypatch) -> None:
    calls: list[tuple[str, str]] = []
    fake = {
        name: (lambda n: lambda spark, d, root: calls.append((n, d)))(name)
        for name in gold_all.JOBS
    }
    monkeypatch.setattr(gold_all, "JOBS", fake)

    gold_all.build(None, ["project-profitability", "churn-features"], "2026-01-14")

    assert calls == [("project-profitability", "2026-01-14"), ("churn-features", "2026-01-14")]
