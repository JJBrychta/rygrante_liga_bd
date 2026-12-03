"""Unit tests for Silver `silver_invoices` & `silver_expenses` (+ `silver_projects`)."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from delta.tables import DeltaTable

from dq.framework import DQGateFailedError
from spark_jobs.bronze.ingest_finance import run as ingest_finance
from spark_jobs.bronze.ingest_reference import run as ingest_reference
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_fx_rates import run as transform_fx_rates
from spark_jobs.silver.transform_invoices_expenses import run
from spark_jobs.silver.transform_projects import run as transform_projects

FRIDAY, SATURDAY, MONDAY = "2026-01-02", "2026-01-03", "2026-01-05"
EXPENSE_HEADER = "exp_id,department,category,amount,currency,expense_date"


def _write(landing: Path, relative: str, text: str) -> None:
    target = landing / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def _land_reference(landing: Path) -> None:
    _write(
        landing,
        "projects/projects.csv",
        "project_id,client_id,budget_eur,status\n"
        "PRJ_1,CLI_1,1000.0,Active\n"
        "PRJ_2,CLI_2,2000.0,Completed\n",
    )
    _write(landing, "survey_questions/survey_questions.json", "[]")


def _land_fx(landing: Path, day: str, usd_eur: float, czk_eur: float) -> None:
    rows = [
        {"rate_date": day, "currency_from": "USD", "currency_to": "EUR", "rate": usd_eur},
        {"rate_date": day, "currency_from": "CZK", "currency_to": "EUR", "rate": czk_eur},
    ]
    _write(landing, f"fx_rates/date={day}/part-000.json", json.dumps(rows))


def _invoice(inv_id: str, amount, currency: str, issued_at: str, **extra) -> dict:
    row = {
        "inv_id": inv_id,
        "client_id": "CLI_1",
        "project_id": "PRJ_1",
        "amount": amount,
        "currency": currency,
        "issued_at": issued_at,
        "paid_at": None,
    }
    return {**row, **extra}


def _land_invoices(landing: Path, day: str, rows: list[dict]) -> None:
    text = "\n".join(json.dumps(row) for row in rows) + "\n"
    _write(landing, f"invoices/date={day}/part-000.jsonl", text)


def _land_expenses(landing: Path, day: str, rows: list[str]) -> None:
    _write(landing, f"expenses/date={day}/part-000.csv", "\n".join([EXPENSE_HEADER, *rows]) + "\n")


def _pipeline(spark, landing: Path, lakehouse: Path, *days: str) -> None:
    """Bronze for every day, then Silver projects + FX + invoices/expenses for the last day."""
    ingest_reference(spark, days[-1], str(landing), str(lakehouse))
    for day in days:
        ingest_finance(spark, day, str(landing), str(lakehouse))
    transform_projects(spark, days[-1], str(lakehouse))
    transform_fx_rates(spark, days[-1], str(lakehouse))
    run(spark, days[-1], str(lakehouse))


def _table(spark, lakehouse: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), *parts))


def test_invoices_dates_credit_notes_fx_and_quarantine(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _land_reference(landing)
    _land_fx(landing, MONDAY, usd_eur=0.9, czk_eur=0.04)
    _land_invoices(
        landing,
        MONDAY,
        [
            _invoice("INV-1", 100.0, "EUR", MONDAY, paid_at=MONDAY),
            _invoice("INV-2", -50.0, "USD", "05.01.2026"),  # European date + credit note
            _invoice("INV-3", 1000.0, "CZK", MONDAY, paid_at="06.01.2026"),
            _invoice("INV-4", 10.0, "EUR", MONDAY, project_id="PRJ_ORPHAN_9"),
            _invoice("INV-5", 10.0, "EUR", "2026/01/05"),  # unknown date format
        ],
    )
    _land_expenses(landing, MONDAY, [f"EXP-1,Data,Training,1.00,EUR,{MONDAY}"])

    _pipeline(spark, landing, lakehouse, MONDAY)

    invoices = {
        r["inv_id"]: r for r in _table(spark, lakehouse, "silver", "silver_invoices").collect()
    }
    assert set(invoices) == {"INV-1", "INV-2", "INV-3"}

    assert invoices["INV-1"]["amount_eur"] == 100.0  # EUR rate is 1.0
    assert invoices["INV-1"]["is_paid"] is True

    credit_note = invoices["INV-2"]
    assert credit_note["issued_date"] == date(2026, 1, 5)  # parsed from 05.01.2026
    assert credit_note["is_credit_note"] is True
    assert credit_note["amount_eur"] == -45.0  # -50 USD x 0.9, kept negative
    assert credit_note["net_amount_eur"] == -45.0
    assert credit_note["paid_date"] is None and credit_note["is_paid"] is False

    assert invoices["INV-3"]["amount_eur"] == 40.0  # 1000 CZK x 0.04
    assert invoices["INV-3"]["paid_date"] == date(2026, 1, 6)
    assert invoices["INV-3"]["is_credit_note"] is False

    quarantine = _table(spark, lakehouse, "silver_quarantine", "invoices").collect()
    assert {r["inv_id"]: r["dq_reasons"] for r in quarantine} == {
        "INV-4": ["orphan_project_id"],
        "INV-5": ["invalid_issued_at"],
    }


def test_weekend_invoice_uses_fridays_rate(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _land_reference(landing)
    _land_fx(landing, FRIDAY, usd_eur=0.8, czk_eur=0.04)  # no FX file on Saturday
    _land_invoices(landing, FRIDAY, [_invoice("INV-F", 10.0, "EUR", FRIDAY)])
    _land_invoices(landing, SATURDAY, [_invoice("INV-S", 100.0, "USD", SATURDAY)])
    _land_expenses(landing, FRIDAY, [f"EXP-F,Data,Training,1.00,EUR,{FRIDAY}"])
    _land_expenses(landing, SATURDAY, [f"EXP-S,Data,Training,50.00,USD,{SATURDAY}"])

    _pipeline(spark, landing, lakehouse, FRIDAY, SATURDAY)

    invoice = _table(spark, lakehouse, "silver", "silver_invoices").first()
    assert (invoice["inv_id"], invoice["fx_rate"], invoice["amount_eur"]) == ("INV-S", 0.8, 80.0)
    expense = _table(spark, lakehouse, "silver", "silver_expenses").first()
    assert (expense["exp_id"], expense["amount_eur"]) == ("EXP-S", 40.0)


def test_expenses_dedup_keeps_original_and_logs_duplicate_rate(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _land_reference(landing)
    _land_fx(landing, MONDAY, usd_eur=0.9, czk_eur=0.04)
    _land_invoices(landing, MONDAY, [_invoice("INV-1", 1.0, "EUR", MONDAY)])
    _land_expenses(
        landing,
        MONDAY,
        [
            f"EXP-1,Engineering,Hardware,10.00,EUR,{MONDAY}",
            f"EXP-1,Engineering,Hardware,10.00,EUR,{MONDAY}",  # exact duplicate
            f"EXP-1,Engineering,Hardware,10.50,EUR,{MONDAY}",  # near duplicate (inflated)
            f"EXP-2,Sales,Travel & Lodging,20.00,USD,{MONDAY}",
            f"EXP-3,Sales,Travel & Lodging,abc,USD,{MONDAY}",  # unparseable amount
        ],
    )

    _pipeline(spark, landing, lakehouse, MONDAY)

    expenses = {
        r["exp_id"]: r for r in _table(spark, lakehouse, "silver", "silver_expenses").collect()
    }
    assert set(expenses) == {"EXP-1", "EXP-2"}
    assert expenses["EXP-1"]["amount"] == 10.0  # lowest amount = the original
    assert expenses["EXP-2"]["amount_eur"] == 18.0  # 20 USD x 0.9

    quarantine = _table(spark, lakehouse, "silver_quarantine", "expenses").collect()
    assert [(r["exp_id"], r["amount_raw"], r["dq_reasons"]) for r in quarantine] == [
        ("EXP-3", "abc", ["invalid_amount"])
    ]

    audit = _table(spark, lakehouse, "dq", "dq_audit_results").filter(
        "table_name = 'silver_expenses' AND check_name = 'duplicate_rate'"
    )
    row = audit.first()
    assert (row["status"], row["failed_count"], row["total_count"]) == ("WARN", 2, 4)


def test_rerun_is_idempotent(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _land_reference(landing)
    _land_fx(landing, MONDAY, usd_eur=0.9, czk_eur=0.04)
    _land_invoices(
        landing,
        MONDAY,
        [
            _invoice("INV-1", 1.0, "EUR", MONDAY),
            _invoice("INV-2", 1.0, "EUR", MONDAY, project_id="PRJ_ORPHAN_1"),
        ],
    )
    _land_expenses(landing, MONDAY, [f"EXP-1,Data,Training,1.00,EUR,{MONDAY}"])

    _pipeline(spark, landing, lakehouse, MONDAY)
    run(spark, MONDAY, str(lakehouse))  # same day again

    assert _table(spark, lakehouse, "silver", "silver_invoices").count() == 1
    assert _table(spark, lakehouse, "silver_quarantine", "invoices").count() == 1
    assert _table(spark, lakehouse, "silver", "silver_expenses").count() == 1


def test_missing_fx_rate_fails_gate_before_writing(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _land_reference(landing)
    _land_fx(landing, MONDAY, usd_eur=0.9, czk_eur=0.04)
    # Issued before the first FX rate -> no rate to convert with.
    _land_invoices(landing, MONDAY, [_invoice("INV-OLD", 10.0, "USD", "2025-12-31")])
    _land_expenses(landing, MONDAY, [f"EXP-1,Data,Training,1.00,EUR,{MONDAY}"])

    with pytest.raises(DQGateFailedError, match="zero_null_amount_eur"):
        _pipeline(spark, landing, lakehouse, MONDAY)

    silver_path = join_path(str(lakehouse), "silver", "silver_invoices")
    assert not DeltaTable.isDeltaTable(spark, silver_path)  # nothing written
