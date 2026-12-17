"""Unit tests for the Bronze, Silver and Gold DQ gate scripts on tiny Delta tables."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from dq.checks import check_min_row_count, check_required_columns
from dq.framework import DQGateFailedError
from spark_jobs.bronze import dq_bronze_gate
from spark_jobs.gold import dq_gold_gate
from spark_jobs.silver import dq_silver_gate

FRIDAY, SUNDAY = "2026-01-09", "2026-01-11"
SCOPE = {"run_id": "test", "batch_date": FRIDAY, "layer": "gold_gate", "table_name": "t"}


@pytest.fixture(autouse=True)
def _free_delta_caches(spark):
    """Each gate test creates ~10 small Delta tables; Delta keeps every table's state cached
    in memory, which exhausts the shared test session. Drop those caches after each test."""
    yield
    spark.catalog.clearCache()
    spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


def _save(df, lakehouse: Path, *parts: str) -> None:
    df.write.format("delta").mode("overwrite").save(str(lakehouse.joinpath(*parts)))


def _audit(spark, lakehouse: Path):
    return spark.read.format("delta").load(str(lakehouse / "dq" / "dq_audit_results"))


# --- dq/checks.py additions ------------------------------------------------------------


def test_required_columns_counts_missing_columns(spark) -> None:
    df = spark.createDataFrame([("a", 1)], "id string, n int")

    ok = check_required_columns(df, ["id", "n"], **SCOPE)
    missing = check_required_columns(df, ["id", "n", "x", "y"], **SCOPE)

    assert (ok.status, ok.failed_count) == ("PASS", 0)
    assert (missing.status, missing.failed_count, missing.total_count) == ("FAIL", 2, 4)


def test_min_row_count_fails_on_empty_table(spark) -> None:
    empty = spark.createDataFrame([], "id string")

    result = check_min_row_count(empty, **SCOPE)

    assert (result.status, result.failed_count, result.total_count) == ("FAIL", 1, 0)


# --- Bronze gate -----------------------------------------------------------------------


def _bronze_table(spark, lakehouse: Path, table: str, *days: str) -> None:
    rows = [
        (f"{table}-{i}", date.fromisoformat(d), datetime(2026, 1, 1), "f")
        for i, d in enumerate(days)
    ]
    df = spark.createDataFrame(
        rows, "id string, _batch_date date, _ingested_at timestamp, _source_file string"
    )
    _save(df, lakehouse, "bronze", table)


def _bronze_lakehouse(spark, lakehouse: Path, day: str, *, skip: set[str] = frozenset()) -> None:
    daily = dq_bronze_gate.MANDATORY_DAILY + dq_bronze_gate.FULL_LOAD
    for table in daily:
        if table not in skip:
            _bronze_table(spark, lakehouse, table, day)
    if "fx_rates" not in skip:
        _bronze_table(spark, lakehouse, "fx_rates", FRIDAY)  # weekdays only


def test_bronze_gate_passes_complete_weekday_and_writes_audit(spark, tmp_path: Path) -> None:
    _bronze_lakehouse(spark, tmp_path, FRIDAY)

    results = dq_bronze_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")

    assert all(r.status == "PASS" for r in results)
    assert {r.table_name for r in results} >= {"timesheets", "fx_rates", "clients"}
    assert "employee_surveys" not in {r.table_name for r in results}  # table not there yet
    assert _audit(spark, tmp_path).where(F.col("layer") == "bronze").count() == len(results)


def test_bronze_gate_allows_missing_fx_on_sunday(spark, tmp_path: Path) -> None:
    _bronze_lakehouse(spark, tmp_path, SUNDAY)

    results = dq_bronze_gate.run(spark, SUNDAY, str(tmp_path), run_id="r1")

    fx = next(
        r for r in results if r.table_name == "fx_rates" and r.check_name == "non_empty_partition"
    )
    assert (fx.status, fx.total_count) == ("PASS", 0)


@pytest.mark.parametrize("missing_table", ["timesheets", "clients"])
def test_bronze_gate_fails_when_a_mandatory_table_is_empty(spark, tmp_path, missing_table) -> None:
    _bronze_lakehouse(spark, tmp_path, FRIDAY, skip={missing_table})

    with pytest.raises(DQGateFailedError, match=missing_table):
        dq_bronze_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")

    failed = _audit(spark, tmp_path).where(F.col("status") == "FAIL").collect()
    assert [row.table_name for row in failed] == [missing_table]  # audit is written first


# --- Silver gate -----------------------------------------------------------------------


def _silver_lakehouse(
    spark, lakehouse: Path, *, invoice_ids=("i1", "i2"), eur=(10.0, 20.0)
) -> None:
    day = date.fromisoformat(FRIDAY)
    for table, key in dq_silver_gate.UNIQUE_KEYS.items():
        if table in ("silver_invoices", "silver_employees_scd2", "silver_fx_rates_daily"):
            continue
        df = spark.createDataFrame(
            [tuple(f"{c}-1" for c in key)], ", ".join(f"{c} string" for c in key)
        )
        df = df.withColumn("_batch_date", F.lit(day)).withColumn("amount_eur", F.lit(5.0))
        _save(df, lakehouse, "silver", table)
    invoices = spark.createDataFrame(
        [(i, day, e) for i, e in zip(invoice_ids, eur)],
        "inv_id string, _batch_date date, amount_eur double",
    )
    _save(invoices, lakehouse, "silver", "silver_invoices")
    scd2 = spark.createDataFrame(
        [("E1", date(2026, 1, 1), date(2026, 1, 5)), ("E1", date(2026, 1, 5), None)],
        "emp_id string, valid_from date, valid_to date",
    )
    _save(scd2, lakehouse, "silver", "silver_employees_scd2")
    fx = spark.createDataFrame(
        [(day, "USD", "EUR", 0.9)],
        "rate_date date, currency_from string, currency_to string, rate double",
    )
    _save(fx, lakehouse, "silver", "silver_fx_rates_daily")


def test_silver_gate_passes_consistent_layer(spark, tmp_path: Path) -> None:
    _silver_lakehouse(spark, tmp_path)

    results = dq_silver_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")

    assert all(r.status == "PASS" for r in results)
    assert {r.layer for r in results} == {"silver_gate"}
    assert "scd2_no_overlaps" in {r.check_name for r in results}


def test_silver_gate_fails_on_duplicate_key(spark, tmp_path: Path) -> None:
    _silver_lakehouse(spark, tmp_path, invoice_ids=("i1", "i1"))

    with pytest.raises(DQGateFailedError, match="silver_invoices.unique_inv_id"):
        dq_silver_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")


def test_silver_gate_fails_on_null_eur_amount(spark, tmp_path: Path) -> None:
    _silver_lakehouse(spark, tmp_path, eur=(10.0, None))

    with pytest.raises(DQGateFailedError, match="zero_null_amount_eur"):
        dq_silver_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")


# --- Gold gate -------------------------------------------------------------------------


def _gold_lakehouse(spark, lakehouse: Path, *, enps: float = 10.0, drop: str | None = None) -> None:
    for mart, contract in dq_gold_gate.CONTRACTS.items():
        values = {c: f"{c}-1" for c in contract.columns}
        for column, (low, _) in contract.bounds.items():
            values[column] = float(max(low, 0))
        if mart == "gold_hr_enps_analytics":
            values["enps_score"] = enps
        values["respondent_count"] = 1.0
        row = {c: values[c] for c in contract.columns if c != drop}
        df = spark.createDataFrame(
            [tuple(row.values())],
            ", ".join(
                f"`{c}` {'double' if isinstance(v, float) else 'string'}" for c, v in row.items()
            ),
        )
        _save(df, lakehouse, "gold", mart)


def test_gold_gate_passes_valid_marts(spark, tmp_path: Path) -> None:
    _gold_lakehouse(spark, tmp_path)

    results = dq_gold_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")

    assert all(r.status == "PASS" for r in results)
    assert len({r.table_name for r in results}) == 5


def test_gold_gate_fails_on_enps_out_of_bounds(spark, tmp_path: Path) -> None:
    _gold_lakehouse(spark, tmp_path, enps=150.0)

    with pytest.raises(DQGateFailedError, match="in_range_enps_score"):
        dq_gold_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")


def test_gold_gate_fails_on_missing_column(spark, tmp_path: Path) -> None:
    _gold_lakehouse(spark, tmp_path, drop="net_revenue_eur")

    with pytest.raises(DQGateFailedError, match="gold_project_profitability.required_columns"):
        dq_gold_gate.run(spark, FRIDAY, str(tmp_path), run_id="r1")
