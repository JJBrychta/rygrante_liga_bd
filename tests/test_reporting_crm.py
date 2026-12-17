"""Unit tests for the CRM reporting helpers (`reporting/crm_metrics.py`)."""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")

from reporting.crm_metrics import (  # noqa: E402
    daily_trends,
    engagement_kpis,
    events_by_tier_and_type,
    filter_engagement,
    top_clients,
)

COLS = [
    "client_id",
    "client_tier",
    "event_type",
    "event_date",
    "event_count",
    "avg_api_latency_ms",
    "critical_ticket_count",
    "pipeline_arr_delta_eur",
]


def _gold() -> pd.DataFrame:
    rows = [
        ("VIP_CORP_001", "Enterprise", "api_call", "2026-01-01", 90, 100.0, 0, 0.0),
        ("VIP_CORP_001", "Enterprise", "support_ticket", "2026-01-01", 10, None, 4, 0.0),
        ("CLI_0002", "Silver", "api_call", "2026-01-01", 10, 200.0, 0, 0.0),
        ("CLI_0002", "Silver", "contract_renewal", "2026-01-02", 5, None, 0, 1500.5),
        ("CLI_0003", "Gold", "page_view", "2026-01-02", 85, None, 0, 0.0),
    ]
    return pd.DataFrame(rows, columns=COLS)


def test_engagement_kpis() -> None:
    kpis = engagement_kpis(_gold())
    assert kpis["total_events"] == 200
    assert kpis["active_clients"] == 3
    assert kpis["vip_events"] == 100
    assert kpis["vip_share_pct"] == 50.0
    # Weighted by calls: (90 * 100 + 10 * 200) / 100, not the plain mean 150.
    assert kpis["avg_api_latency_ms"] == 110.0
    assert kpis["critical_tickets"] == 4
    assert kpis["pipeline_arr_delta_eur"] == 1500.5


def test_engagement_kpis_empty() -> None:
    kpis = engagement_kpis(_gold().iloc[0:0])
    assert kpis["total_events"] == 0
    assert kpis["vip_share_pct"] is None
    assert kpis["avg_api_latency_ms"] is None


def test_filter_engagement_by_date_and_tier() -> None:
    gold = _gold()
    assert filter_engagement(gold, start="2026-01-02")["event_count"].sum() == 90
    assert filter_engagement(gold, end="2026-01-01")["event_count"].sum() == 110
    assert set(filter_engagement(gold, tiers=["Silver"])["client_id"]) == {"CLI_0002"}
    assert filter_engagement(gold, "2026-01-02", "2026-01-02", ["Enterprise"]).empty


def test_events_by_tier_and_type() -> None:
    out = events_by_tier_and_type(_gold())
    enterprise = out[out["client_tier"] == "Enterprise"].set_index("event_type")["event_count"]
    assert enterprise.to_dict() == {"api_call": 90, "support_ticket": 10}
    assert out["event_count"].sum() == 200


def test_daily_trends() -> None:
    out = daily_trends(_gold())
    assert list(out["events"]) == [110, 90]
    assert list(out["vip_share_pct"]) == [pytest.approx(90.91), 0.0]
    assert out.loc[0, "avg_api_latency_ms"] == pytest.approx(110.0)
    assert pd.isna(out.loc[1, "avg_api_latency_ms"])
    assert list(out["critical_tickets"]) == [4, 0]
    assert daily_trends(_gold().iloc[0:0]).empty


def test_top_clients() -> None:
    out = top_clients(_gold(), n=2)
    assert list(out["client_id"]) == ["VIP_CORP_001", "CLI_0003"]
    assert list(out["share_pct"]) == [50.0, 42.5]
