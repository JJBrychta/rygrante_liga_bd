"""Pure pandas helpers for the CRM Client Engagement view.

Input is `gold/gold_client_engagement`, grain `(client_id, client_tier, event_type,
event_date)` with `event_count`, `avg_api_latency_ms`, `critical_ticket_count` and
`pipeline_arr_delta_eur`. No Streamlit here, so every function is unit-testable.
"""

from __future__ import annotations

import pandas as pd

VIP_CLIENT_ID = "VIP_CORP_001"


def filter_engagement(
    df: pd.DataFrame,
    start: object | None = None,
    end: object | None = None,
    tiers: list[str] | None = None,
) -> pd.DataFrame:
    """Keep rows inside `[start, end]` (by `event_date`) and the chosen client tiers."""
    out = df.copy()
    dates = pd.to_datetime(out["event_date"])
    if start is not None:
        out = out[dates >= pd.Timestamp(start)]
        dates = dates[out.index]
    if end is not None:
        out = out[dates <= pd.Timestamp(end)]
    if tiers:
        out = out[out["client_tier"].isin(tiers)]
    return out


def _weighted_latency(df: pd.DataFrame) -> float | None:
    """Average API latency over all `api_call` events (weighted by `event_count`)."""
    api = df[(df["event_type"] == "api_call") & df["avg_api_latency_ms"].notna()]
    calls = api["event_count"].sum()
    if calls == 0:
        return None
    return round(float((api["avg_api_latency_ms"] * api["event_count"]).sum() / calls), 1)


def engagement_kpis(df: pd.DataFrame) -> dict[str, float | int | None]:
    """Headline numbers for the KPI cards."""
    total = int(df["event_count"].sum())
    vip = int(df.loc[df["client_id"] == VIP_CLIENT_ID, "event_count"].sum())
    return {
        "total_events": total,
        "active_clients": int(df["client_id"].nunique()),
        "vip_events": vip,
        "vip_share_pct": round(vip / total * 100, 2) if total else None,
        "avg_api_latency_ms": _weighted_latency(df),
        "critical_tickets": int(df["critical_ticket_count"].sum()),
        "pipeline_arr_delta_eur": round(float(df["pipeline_arr_delta_eur"].sum()), 2),
    }


def events_by_tier_and_type(df: pd.DataFrame) -> pd.DataFrame:
    """Event volume per `(client_tier, event_type)`, long format for a stacked bar chart."""
    return (
        df.groupby(["client_tier", "event_type"], as_index=False)["event_count"]
        .sum()
        .sort_values(["client_tier", "event_type"], ignore_index=True)
    )


def daily_trends(df: pd.DataFrame) -> pd.DataFrame:
    """One row per `event_date`: events, VIP share, API latency and critical tickets."""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "event_date",
                "events",
                "vip_events",
                "vip_share_pct",
                "avg_api_latency_ms",
                "critical_tickets",
            ]
        )
    rows = []
    for event_date, day in df.groupby("event_date"):
        events = int(day["event_count"].sum())
        vip = int(day.loc[day["client_id"] == VIP_CLIENT_ID, "event_count"].sum())
        rows.append(
            {
                "event_date": pd.Timestamp(event_date),
                "events": events,
                "vip_events": vip,
                "vip_share_pct": round(vip / events * 100, 2) if events else None,
                "avg_api_latency_ms": _weighted_latency(day),
                "critical_tickets": int(day["critical_ticket_count"].sum()),
            }
        )
    return pd.DataFrame(rows).sort_values("event_date", ignore_index=True)


def top_clients(df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    """The `n` clients with the most events, with their share of all traffic."""
    total = df["event_count"].sum()
    out = (
        df.groupby(["client_id", "client_tier"], as_index=False)
        .agg(
            events=("event_count", "sum"),
            critical_tickets=("critical_ticket_count", "sum"),
            pipeline_arr_delta_eur=("pipeline_arr_delta_eur", "sum"),
        )
        .sort_values("events", ascending=False, ignore_index=True)
        .head(n)
    )
    out["share_pct"] = (out["events"] / total * 100).round(2) if total else None
    return out
