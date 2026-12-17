"""Unit tests for the HR / eNPS reporting helpers (`reporting/hr_metrics.py`)."""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")

from reporting.hr_metrics import (  # noqa: E402
    attrition_by,
    churn_by_compa_bucket,
    company_enps,
    driver_scores,
    enps,
    enps_by,
    filter_waves,
)


def _gold() -> pd.DataFrame:
    cols = [
        "department",
        "seniority_level",
        "work_mode",
        "survey_wave",
        "respondent_count",
        "promoters",
        "passives",
        "detractors",
        "avg_q02_work_life_balance",
        "avg_q03_compensation_fairness",
        "headcount",
        "voluntary_attrition_rate",
        "involuntary_attrition_rate",
    ]
    rows = [
        # Data/Senior/Remote answered in 2 waves: attrition is repeated on both rows.
        ("Data", "Senior", "Remote", 1, 10, 6, 2, 2, 4.0, 3.0, 20, 10.0, 5.0),
        ("Data", "Senior", "Remote", 2, 10, 2, 2, 6, 2.0, None, 20, 10.0, 5.0),
        ("Sales", "Junior", "Onsite", 1, 30, 3, 9, 18, 3.0, 2.0, 80, 25.0, 0.0),
    ]
    return pd.DataFrame(rows, columns=cols)


def test_enps_formula() -> None:
    assert enps(6, 2, 10) == 40.0
    assert enps(0, 10, 10) == -100.0
    assert enps(0, 0, 0) is None


def test_company_enps_sums_counts_before_dividing() -> None:
    out = company_enps(_gold())
    assert out["respondents"] == 50
    # (11 promoters - 26 detractors) / 50 = -30, not the mean of the group scores.
    assert out["enps"] == -30.0
    assert company_enps(filter_waves(_gold(), [1]))["enps"] == round((9 - 20) / 40 * 100, 1)


def test_enps_by_department() -> None:
    out = enps_by(_gold(), "department").set_index("department")["enps"]
    assert out.to_dict() == {"Data": 0.0, "Sales": -50.0}


def test_driver_scores_weighted_and_skip_nulls() -> None:
    out = driver_scores(_gold()).set_index("driver")["avg_score"]
    assert out["q02_work_life_balance"] == round((4 * 10 + 2 * 10 + 3 * 30) / 50, 2)
    # The NULL Q03 on wave 2 is left out, not counted as 0.
    assert out["q03_compensation_fairness"] == round((3 * 10 + 2 * 30) / 40, 2)

    by_dept = driver_scores(_gold(), "department")
    data_q02 = by_dept[
        (by_dept["department"] == "Data") & (by_dept["driver"] == "q02_work_life_balance")
    ]
    assert data_q02["avg_score"].item() == 3.0


def test_attrition_counts_each_group_once() -> None:
    out = attrition_by(_gold(), "work_mode").set_index("work_mode")
    assert out.loc["Remote", "headcount"] == 20  # not 40: the wave-2 row is a repeat
    assert out.loc["Remote", "voluntary_attrition_rate"] == 10.0
    assert out.loc["Onsite", "voluntary_attrition_rate"] == 25.0
    total = attrition_by(_gold().assign(company="all"), "company")
    # (2 + 20 voluntary leavers) / 100 employees
    assert total["voluntary_attrition_rate"].item() == 22.0


def test_churn_by_compa_bucket() -> None:
    features = pd.DataFrame(
        {
            "emp_id": ["E1", "E2", "E3", "E4", "E5"],
            "compa_ratio": [0.8, 0.85, 1.0, 1.2, None],
            "churned_within_quarter": [1, 0, 0, 1, 1],
        }
    )
    out = churn_by_compa_bucket(features).set_index("compa_bucket")
    assert list(out["employees"]) == [2, 1, 1]
    assert list(out["churn_rate_pct"]) == [50.0, 0.0, 100.0]


def test_filter_comments() -> None:
    from reporting.hr_metrics import filter_comments

    answers = pd.DataFrame(
        {
            "survey_wave": [1, 1, 1, 2],
            "submitted_at": pd.to_datetime(
                ["2026-01-09 08:00", "2026-01-09 09:00", "2026-01-10 08:00", "2026-04-01 08:00"]
            ),
            "question_id": ["Q02", "Q03", "Q02", "Q02"],
            "dimension": [
                "work_life_balance",
                "compensation_fairness",
                "work_life_balance",
                "work_life_balance",
            ],
            "numeric_score": [1, 5, 2, 4],
            "written_answer": ["Too many late calls", "Fair pay", None, "Better balance now"],
        }
    )
    assert len(filter_comments(answers)) == 3  # the NULL comment is dropped
    wlb = filter_comments(answers, dimensions=["work_life_balance"], score_range=(1, 2))
    assert list(wlb["written_answer"]) == ["Too many late calls"]
    assert list(filter_comments(answers, search="BALANCE")["survey_wave"]) == [2]
    assert list(filter_comments(answers, waves=[1])["question_id"]) == ["Q03", "Q02"]
