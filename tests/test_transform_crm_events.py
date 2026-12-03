"""Unit tests for the Silver CRM events transformation (`silver_crm_events`)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_crm_events import run

PAYLOADS = {
    "page_view": {"path": "/dashboard", "referrer": "seo", "duration_sec": 30, "device": "mobile"},
    "support_ticket": {
        "ticket_id": "TCK-1",
        "severity": "critical",
        "module": "rbac",
        "sla_hours": 4,
    },
    "contract_renewal": {
        "opportunity_id": "OPP-1",
        "stage": "proposal",
        "arr_delta_eur": 1000.5,
        "probability": 0.7,
    },
    "api_call": {"endpoint": "/v1/x", "status_code": 200, "latency_ms": 120, "region": "eu-west-1"},
    "meeting_logged": {
        "meeting_type": "qbr",
        "attendees_count": 5,
        "outcome": "aligned",
        "next_step_days": 7,
    },
}


def _event(event_id, client_id, event_type, ts="2026-01-09T10:00:00Z", payload=None) -> tuple:
    raw = payload if isinstance(payload, str) else json.dumps(payload or PAYLOADS[event_type])
    return (event_id, client_id, event_type, ts, raw)


def _write_bronze(spark, lakehouse: Path, batch_date: str, rows: list[tuple]) -> None:
    cols = (
        "event_id string, client_id string, event_type string, timestamp string, payload_raw string"
    )
    (
        spark.createDataFrame(rows, cols)
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(f"date={batch_date}/part-000.jsonl"))
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .save(join_path(str(lakehouse), "bronze", "crm_events"))
    )


def _write_clients(spark, lakehouse: Path) -> None:
    rows = [("VIP_CORP_001", "Vip Corp", "Enterprise"), ("CLI_0002", "Small Co", "Silver")]
    spark.createDataFrame(rows, "client_id string, client_name string, tier string").write.format(
        "delta"
    ).mode("overwrite").save(join_path(str(lakehouse), "silver", "silver_clients"))


def _read(spark, lakehouse: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), *parts))


@pytest.mark.parametrize("strategy", ["broadcast", "shuffle"])
def test_transform_crm_events(spark, tmp_path: Path, strategy: str) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_clients(spark, lakehouse)
    day1 = [
        _event("EVT-1", "VIP_CORP_001", "page_view"),
        _event("EVT-1", "VIP_CORP_001", "page_view", ts="2026-01-09T11:00:00Z"),  # later dup
        _event("EVT-2", "VIP_CORP_001", "support_ticket"),
        _event("EVT-3", "CLI_0002", "contract_renewal"),
        _event("EVT-4", "CLI_0002", "api_call"),
        _event("EVT-5", "CLI_0002", "meeting_logged"),
        _event("EVT-6", "CLI_9999", "api_call"),  # orphan client
        _event("EVT-7", "CLI_0002", "api_call", ts="not-a-date"),
        _event("EVT-8", "CLI_0002", "webinar", payload="{}"),  # unknown type
        _event("EVT-9", "CLI_0002", "page_view", payload="{broken"),
        _event("EVT-10", "CLI_0002", "api_call", payload={"endpoint": "/v1/x"}),
    ]
    _write_bronze(spark, lakehouse, "2026-01-09", day1)

    for _ in range(2):  # re-running the same batch must give identical results
        stats = run(spark, "2026-01-09", str(lakehouse), run_id="test", join_strategy=strategy)

    events = _read(spark, lakehouse, "silver", "silver_crm_events")
    quarantine = _read(spark, lakehouse, "silver_quarantine", "crm_events")

    # 1. Five valid, unique events; nothing lost (11 bronze = 5 valid + 6 quarantined).
    assert sorted(r.event_id for r in events.collect()) == [
        "EVT-1",
        "EVT-2",
        "EVT-3",
        "EVT-4",
        "EVT-5",
    ]
    assert stats["bronze_rows"] == 11 and stats["events"] + stats["events_quarantined"] == 11

    # 2. Dedup keeps the earliest timestamp; event_ts is a UTC TIMESTAMP.
    evt1 = events.filter("event_id = 'EVT-1'").first()
    assert evt1["event_ts"].hour == 10
    assert str(evt1["event_date"]) == "2026-01-09"

    # 3. Enrichment with silver_clients.
    assert {(r.event_id, r.client_tier) for r in events.collect()} >= {("EVT-1", "Enterprise")}

    # 4. Typed payload columns only for their own event_type.
    row = {r.event_id: r for r in events.collect()}
    assert row["EVT-1"]["page_duration_sec"] == 30 and row["EVT-1"]["api_latency_ms"] is None
    assert row["EVT-2"]["is_critical_ticket"] is True and row["EVT-2"]["ticket_sla_hours"] == 4
    assert row["EVT-3"]["renewal_arr_delta_eur"] == 1000.5
    assert row["EVT-4"]["api_latency_ms"] == 120 and row["EVT-4"]["is_critical_ticket"] is False
    assert row["EVT-5"]["meeting_attendees_count"] == 5
    assert row["EVT-5"]["payload_raw"].startswith("{")

    # 5. Quarantine reasons.
    reasons = {r.event_id: list(r.dq_reasons) for r in quarantine.collect()}
    assert reasons == {
        "EVT-1": ["duplicate_event_id"],
        "EVT-6": ["unknown_client_id"],
        "EVT-7": ["invalid_timestamp"],
        "EVT-8": ["invalid_event_type"],
        "EVT-9": ["invalid_payload"],
        "EVT-10": ["payload_missing_field"],
    }

    # 6. An event_id accepted in an earlier batch is a duplicate in a later one.
    _write_bronze(spark, lakehouse, "2026-01-10", [day1[2]])
    run(spark, "2026-01-10", str(lakehouse), run_id="test", join_strategy=strategy)
    day2 = _read(spark, lakehouse, "silver_quarantine", "crm_events").filter(
        "_batch_date = DATE '2026-01-10'"
    )
    assert [list(r.dq_reasons) for r in day2.collect()] == [["duplicate_event_id"]]
    assert _read(spark, lakehouse, "silver", "silver_crm_events").count() == 5
