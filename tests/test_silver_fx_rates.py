"""Unit tests for Silver FX rates (`silver_fx_rates_daily`): calendar spine + LOCF."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.bronze.ingest_finance import run as ingest_finance
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_fx_rates import run

# Fri 2026-01-02 and Mon 2026-01-05 have files; Sat 03 and Sun 04 do not.
FRIDAY, MONDAY = "2026-01-02", "2026-01-05"


def _fx_day(landing: Path, batch_date: str, eur_usd, usd_eur) -> None:
    """Land one weekday fx_rates file with two pairs (values may be raw strings)."""
    rows = [
        {"rate_date": batch_date, "currency_from": "EUR", "currency_to": "USD", "rate": eur_usd},
        {"rate_date": batch_date, "currency_from": "USD", "currency_to": "EUR", "rate": usd_eur},
    ]
    partition = landing / "fx_rates" / f"date={batch_date}"
    partition.mkdir(parents=True, exist_ok=True)
    (partition / "part-000.json").write_text(json.dumps(rows), encoding="utf-8")


def _bronze(spark, landing: Path, lakehouse: Path, *days: str) -> None:
    for day in days:
        ingest_finance(spark, day, str(landing), str(lakehouse))


def _silver(spark, lakehouse: Path):
    path = join_path(str(lakehouse), "silver", "silver_fx_rates_daily")
    return spark.read.format("delta").load(path)


def _rates(df) -> dict[tuple[date, str], tuple[float, bool, date]]:
    """{(rate_date, 'EUR->USD'): (rate, is_filled, source_rate_date)}"""
    return {
        (r["rate_date"], f"{r['currency_from']}->{r['currency_to']}"): (
            r["rate"],
            r["is_filled"],
            r["source_rate_date"],
        )
        for r in df.collect()
    }


def test_weekend_is_forward_filled_from_friday(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _fx_day(landing, FRIDAY, 1.08, 0.92)
    _fx_day(landing, MONDAY, 1.10, 0.91)
    _bronze(spark, landing, lakehouse, FRIDAY, MONDAY)

    run(spark, MONDAY, str(lakehouse))

    silver = _silver(spark, lakehouse)
    assert silver.count() == 8  # 4 days (Fri..Mon) x 2 pairs
    assert silver.filter("rate IS NULL").count() == 0
    assert dict(silver.dtypes)["rate"] == "double"
    assert dict(silver.dtypes)["rate_date"] == "date"

    rates = _rates(silver)
    friday, saturday, sunday, monday = (date(2026, 1, d) for d in (2, 3, 4, 5))
    assert rates[(friday, "EUR->USD")] == (1.08, False, friday)
    assert rates[(saturday, "EUR->USD")] == (1.08, True, friday)  # LOCF from Friday
    assert rates[(sunday, "USD->EUR")] == (0.92, True, friday)
    assert rates[(monday, "EUR->USD")] == (1.10, False, monday)  # Monday's own rate


def test_rerun_and_backfill_are_idempotent(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _fx_day(landing, FRIDAY, 1.08, 0.92)
    _fx_day(landing, MONDAY, 1.10, 0.91)
    _bronze(spark, landing, lakehouse, FRIDAY, MONDAY)

    run(spark, MONDAY, str(lakehouse))
    run(spark, MONDAY, str(lakehouse))  # same day again
    assert _silver(spark, lakehouse).count() == 8

    run(spark, FRIDAY, str(lakehouse))  # backfill of an older day must not shrink the table
    silver = _silver(spark, lakehouse)
    assert silver.count() == 8
    assert silver.agg({"rate_date": "max"}).first()[0] == date(2026, 1, 5)


def test_spine_extends_to_batch_date_without_file(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _fx_day(landing, FRIDAY, 1.08, 0.92)
    _bronze(spark, landing, lakehouse, FRIDAY)

    run(spark, "2026-01-04", str(lakehouse))  # Sunday: no file, still needs a rate

    rates = _rates(_silver(spark, lakehouse))
    assert len(rates) == 6  # Fri, Sat, Sun x 2 pairs
    assert rates[(date(2026, 1, 4), "EUR->USD")] == (1.08, True, date(2026, 1, 2))


def test_invalid_rate_is_quarantined_and_gap_filled(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _fx_day(landing, FRIDAY, 1.08, 0.92)
    _fx_day(landing, MONDAY, "abc", -0.5)  # unparseable and negative rate
    _bronze(spark, landing, lakehouse, FRIDAY, MONDAY)

    run(spark, MONDAY, str(lakehouse))

    quarantine = spark.read.format("delta").load(
        join_path(str(lakehouse), "silver_quarantine", "fx_rates")
    )
    bad = {r["rate_raw"]: r["dq_reasons"] for r in quarantine.collect()}
    assert bad == {"abc": ["invalid_rate"], "-0.5": ["invalid_rate"]}

    # Monday's bad rates are replaced by Friday's last valid rate instead of NULL.
    rates = _rates(_silver(spark, lakehouse))
    assert rates[(date(2026, 1, 5), "EUR->USD")] == (1.08, True, date(2026, 1, 2))


def test_dq_gate_fails_when_a_pair_has_no_rate_yet(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _fx_day(landing, FRIDAY, 1.08, "not-a-number")  # USD->EUR never gets a valid rate...
    _fx_day(landing, MONDAY, 1.10, 0.91)  # ...until Monday
    _bronze(spark, landing, lakehouse, FRIDAY, MONDAY)

    with pytest.raises(DQGateFailedError, match="not_null_rate"):
        run(spark, MONDAY, str(lakehouse))

    audit = spark.read.format("delta").load(join_path(str(lakehouse), "dq", "dq_audit_results"))
    row = audit.filter("table_name = 'silver_fx_rates_daily'").first()
    assert (row["status"], row["failed_count"]) == ("FAIL", 3)  # Fri, Sat, Sun USD->EUR
