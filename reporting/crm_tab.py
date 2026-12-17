"""Streamlit tab: CRM Client Engagement (reads only `gold/gold_client_engagement`)."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from reporting.crm_metrics import (
    VIP_CLIENT_ID,
    daily_trends,
    engagement_kpis,
    events_by_tier_and_type,
    filter_engagement,
    top_clients,
)
from reporting.db import read_delta_table

TABLE = "gold/gold_client_engagement"


def render_crm_tab() -> None:
    st.subheader("CRM Client Engagement")
    gold = read_delta_table(TABLE)
    if gold is None or gold.empty:
        st.info(f"`{TABLE}` is not built yet. Run `make -f MakefileL gold-crm` first.")
        return

    first, last = gold["event_date"].min(), gold["event_date"].max()
    col_dates, col_tiers = st.columns([2, 3])
    picked = col_dates.date_input(
        "Event date range", value=(first, last), min_value=first, max_value=last, key="crm_dates"
    )
    start, end = picked if isinstance(picked, tuple) and len(picked) == 2 else (first, last)
    tiers_all = sorted(gold["client_tier"].dropna().unique())
    tiers = col_tiers.multiselect("Client tier", tiers_all, default=tiers_all, key="crm_tiers")

    df = filter_engagement(gold, start, end, tiers)
    if df.empty:
        st.warning("No events for this filter.")
        return

    kpis = engagement_kpis(df)
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Events", f"{kpis['total_events']:,}")
    c2.metric("Active clients", kpis["active_clients"])
    c3.metric(
        "VIP share", f"{kpis['vip_share_pct']:.1f} %", help=f"Share of events from {VIP_CLIENT_ID}"
    )
    latency = kpis["avg_api_latency_ms"]
    c4.metric("Avg API latency", "n/a" if latency is None else f"{latency:.0f} ms")
    c5.metric("Critical tickets", f"{kpis['critical_tickets']:,}")
    st.caption(f"Pipeline ARR delta from renewals: **{kpis['pipeline_arr_delta_eur']:,.0f} EUR**")

    left, right = st.columns(2)
    by_type = events_by_tier_and_type(df)
    left.plotly_chart(
        px.bar(
            by_type,
            x="client_tier",
            y="event_count",
            color="event_type",
            title="Event volume by client tier and event type",
            labels={"client_tier": "Client tier", "event_count": "Events"},
        ),
        use_container_width=True,
    )
    top = top_clients(df)
    right.plotly_chart(
        px.bar(
            top,
            x="share_pct",
            y="client_id",
            orientation="h",
            color="client_tier",
            title="Top 10 clients by share of events (%)",
            labels={"share_pct": "% of events", "client_id": ""},
        ).update_yaxes(categoryorder="total ascending"),
        use_container_width=True,
    )

    trends = daily_trends(df)
    st.plotly_chart(
        px.line(
            trends,
            x="event_date",
            y="vip_share_pct",
            markers=True,
            title=f"{VIP_CLIENT_ID} daily traffic share (%)",
            labels={"event_date": "", "vip_share_pct": "% of events"},
        ),
        use_container_width=True,
    )
    left, right = st.columns(2)
    left.plotly_chart(
        px.line(
            trends,
            x="event_date",
            y="avg_api_latency_ms",
            markers=True,
            title="Average API latency (ms)",
            labels={"event_date": "", "avg_api_latency_ms": "ms"},
        ),
        use_container_width=True,
    )
    right.plotly_chart(
        px.bar(
            trends,
            x="event_date",
            y="critical_tickets",
            title="Critical support tickets per day",
            labels={"event_date": "", "critical_tickets": "Tickets"},
        ),
        use_container_width=True,
    )

    with st.expander("Top clients table"):
        st.dataframe(top, use_container_width=True, hide_index=True)
