"""Streamlit tab: HR, Attrition & eNPS.

Reads `gold/gold_hr_enps_analytics` and `gold/gold_employee_churn_features`.
"""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from reporting.db import read_delta_table
from reporting.hr_metrics import (
    attrition_by,
    churn_by_compa_bucket,
    company_enps,
    driver_scores,
    enps_by,
    filter_waves,
)

ENPS_TABLE = "gold/gold_hr_enps_analytics"
CHURN_TABLE = "gold/gold_employee_churn_features"
DIMENSIONS = {"Department": "department", "Seniority": "seniority_level", "Work mode": "work_mode"}


def _render_enps(df) -> tuple[str, str]:
    summary = company_enps(df)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Company eNPS", "n/a" if summary["enps"] is None else f"{summary['enps']:+.1f}")
    c2.metric("Respondents", f"{summary['respondents']:,}")
    c3.metric("Promoters", f"{summary['promoters']:,}")
    c4.metric("Detractors", f"{summary['detractors']:,}")

    label = st.radio("Break down by", list(DIMENSIONS), horizontal=True, key="hr_dim")
    dimension = DIMENSIONS[label]
    left, right = st.columns(2)
    by_dim = enps_by(df, dimension)
    left.plotly_chart(
        px.bar(
            by_dim,
            x=dimension,
            y="enps",
            color="enps",
            color_continuous_scale="RdYlGn",
            range_color=(-100, 100),
            title=f"eNPS by {label.lower()}",
            labels={dimension: label, "enps": "eNPS"},
            hover_data=["respondent_count", "promoters", "detractors"],
        ),
        use_container_width=True,
    )
    drivers = driver_scores(df, dimension)
    right.plotly_chart(
        px.density_heatmap(
            drivers,
            x=dimension,
            y="driver",
            z="avg_score",
            histfunc="avg",
            text_auto=".2f",
            color_continuous_scale="RdYlGn",
            range_color=(1, 5),
            title="Driver scores Q02-Q10 (1-5)",
            labels={dimension: label, "driver": "", "avg_score": "Avg score"},
        ),
        use_container_width=True,
    )
    return dimension, label


def _render_attrition(df, dimension: str, label: str) -> None:
    st.markdown("#### Attrition")
    attrition = attrition_by(df, dimension)
    long = attrition.melt(
        id_vars=[dimension, "headcount"],
        value_vars=["voluntary_attrition_rate", "involuntary_attrition_rate"],
        var_name="type",
        value_name="rate",
    )
    long["type"] = long["type"].str.replace("_attrition_rate", "", regex=False)
    left, right = st.columns(2)
    left.plotly_chart(
        px.bar(
            long,
            x=dimension,
            y="rate",
            color="type",
            barmode="group",
            title=f"Attrition by {label.lower()} (%)",
            labels={dimension: label, "rate": "% of headcount"},
            hover_data=["headcount"],
        ),
        use_container_width=True,
    )
    features = read_delta_table(CHURN_TABLE)
    if features is None or features.empty:
        right.info(f"`{CHURN_TABLE}` is not built yet.")
        return
    buckets = churn_by_compa_bucket(features)
    right.plotly_chart(
        px.bar(
            buckets,
            x="compa_bucket",
            y="churn_rate_pct",
            title="Churn within the quarter by compa ratio",
            labels={"compa_bucket": "Pay vs. peer median", "churn_rate_pct": "% churned"},
            hover_data=["employees", "churned"],
        ),
        use_container_width=True,
    )
    st.caption(
        "Attrition is counted over all employees of a group (latest SCD2 version). "
        "Compa-ratio churn comes from the point-in-time ML feature table (day-17 cut-off, "
        "90-day horizon)."
    )


def render_hr_tab() -> None:
    st.subheader("HR, Attrition & eNPS Pulse")
    gold = read_delta_table(ENPS_TABLE)
    if gold is None or gold.empty:
        st.info(f"`{ENPS_TABLE}` is not built yet. Run `make -f MakefileL gold-hr` first.")
        return

    waves_all = sorted(int(w) for w in gold["survey_wave"].dropna().unique())
    waves = st.multiselect("Survey wave", waves_all, default=waves_all, key="hr_waves")
    df = filter_waves(gold, waves)
    if df.empty:
        st.warning("No survey responses for this filter.")
        return

    dimension, label = _render_enps(df)
    _render_attrition(df, dimension, label)
