"""Pure pandas helpers for the HR, Attrition & eNPS view.

Inputs:
- `gold/gold_hr_enps_analytics`, grain `(department, seniority_level, work_mode, survey_wave)`
  with `respondent_count`, `promoters`, `passives`, `detractors`, `enps_score`,
  `avg_q02_*` ... `avg_q10_*`, `headcount`, `voluntary_attrition_rate`,
  `involuntary_attrition_rate` (attrition repeats on every wave row of a group).
- `gold/gold_employee_churn_features`, grain `emp_id`, with `compa_ratio` and the target
  `churned_within_quarter`.

eNPS is never averaged across groups: promoters and detractors are summed first, then
`enps = (% promoters - % detractors)`, so small groups do not get the same weight as big ones.
"""

from __future__ import annotations

import pandas as pd

GROUP = ["department", "seniority_level", "work_mode"]
DRIVER_PREFIX = "avg_q"
COMPA_BUCKETS = [0.0, 0.9, 1.1, float("inf")]
COMPA_LABELS = ["< 0.90 (underpaid)", "0.90 - 1.10 (at market)", "> 1.10 (overpaid)"]


def enps(promoters: float, detractors: float, respondents: float) -> float | None:
    """eNPS in points (-100..100), or None when nobody answered."""
    if not respondents:
        return None
    return round((promoters - detractors) / respondents * 100, 1)


def filter_waves(df: pd.DataFrame, waves: list[int] | None = None) -> pd.DataFrame:
    """Keep only the selected survey waves (all when `waves` is empty)."""
    return df[df["survey_wave"].isin(waves)] if waves else df


def company_enps(df: pd.DataFrame) -> dict[str, float | int | None]:
    """Company-wide eNPS and the respondent mix."""
    respondents = int(df["respondent_count"].sum())
    promoters = int(df["promoters"].sum())
    detractors = int(df["detractors"].sum())
    return {
        "respondents": respondents,
        "promoters": promoters,
        "passives": int(df["passives"].sum()),
        "detractors": detractors,
        "enps": enps(promoters, detractors, respondents),
    }


def enps_by(df: pd.DataFrame, dimension: str) -> pd.DataFrame:
    """eNPS per value of `dimension` (e.g. `department`), from summed counts."""
    out = df.groupby(dimension, as_index=False)[
        ["respondent_count", "promoters", "passives", "detractors"]
    ].sum()
    out["enps"] = [
        enps(p, d, r)
        for p, d, r in zip(out["promoters"], out["detractors"], out["respondent_count"])
    ]
    return out.sort_values("enps", ascending=False, ignore_index=True)


def driver_columns(df: pd.DataFrame) -> list[str]:
    return sorted(c for c in df.columns if c.startswith(DRIVER_PREFIX))


def driver_scores(df: pd.DataFrame, dimension: str | None = None) -> pd.DataFrame:
    """Average 1-5 score per driver (Q02-Q10), weighted by `respondent_count`.

    Long format: `driver`, `avg_score` (+ `dimension` when given).
    """
    drivers = driver_columns(df)
    keys = [dimension] if dimension else []
    rows = []
    for key, group in df.groupby(keys) if keys else [((), df)]:
        for col in drivers:
            valid = group[group[col].notna()]
            weight = valid["respondent_count"].sum()
            if not weight:
                continue
            row = {
                "driver": col.removeprefix("avg_"),
                "avg_score": round(
                    float((valid[col] * valid["respondent_count"]).sum() / weight), 2
                ),
            }
            if dimension:
                row[dimension] = key[0] if isinstance(key, tuple) else key
            rows.append(row)
    return pd.DataFrame(rows, columns=["driver", "avg_score", *keys])


def attrition_by(df: pd.DataFrame, dimension: str) -> pd.DataFrame:
    """Voluntary / involuntary attrition (%) per value of `dimension`.

    Attrition is repeated on every wave row of a group, so each group is counted once;
    rates are turned back into leaver counts, summed, then divided by summed headcount.
    """
    groups = df.drop_duplicates(GROUP).copy()
    groups["_vol"] = groups["voluntary_attrition_rate"].fillna(0) * groups["headcount"] / 100
    groups["_invol"] = groups["involuntary_attrition_rate"].fillna(0) * groups["headcount"] / 100
    out = groups.groupby(dimension, as_index=False)[["headcount", "_vol", "_invol"]].sum()
    out["voluntary_attrition_rate"] = (out["_vol"] / out["headcount"] * 100).round(2)
    out["involuntary_attrition_rate"] = (out["_invol"] / out["headcount"] * 100).round(2)
    return out.drop(columns=["_vol", "_invol"]).sort_values(dimension, ignore_index=True)


def churn_by_compa_bucket(features: pd.DataFrame) -> pd.DataFrame:
    """Share of employees who churned within the quarter, per `compa_ratio` bucket."""
    df = features[features["compa_ratio"].notna()].copy()
    df["compa_bucket"] = pd.cut(df["compa_ratio"], COMPA_BUCKETS, labels=COMPA_LABELS, right=False)
    out = (
        df.groupby("compa_bucket", observed=False)
        .agg(employees=("emp_id", "count"), churned=("churned_within_quarter", "sum"))
        .reset_index()
    )
    out["churn_rate_pct"] = (
        out["churned"] / out["employees"].where(out["employees"] > 0) * 100
    ).round(2)
    out["compa_bucket"] = out["compa_bucket"].astype(str)
    return out


def filter_comments(
    answers: pd.DataFrame,
    dimensions: list[str] | None = None,
    score_range: tuple[int, int] | None = None,
    search: str = "",
    waves: list[int] | None = None,
) -> pd.DataFrame:
    """Written answers from `silver_survey_answers`, filtered for the comment browser.

    Blank comments are already NULL in Silver (`has_written_comment = false`) and are left out.
    """
    df = answers[answers["written_answer"].notna()]
    if dimensions:
        df = df[df["dimension"].isin(dimensions)]
    if score_range is not None:
        low, high = score_range
        df = df[df["numeric_score"].between(low, high)]
    if waves:
        df = df[df["survey_wave"].isin(waves)]
    if search.strip():
        df = df[df["written_answer"].str.contains(search.strip(), case=False, regex=False)]
    columns = [
        "survey_wave",
        "submitted_at",
        "question_id",
        "dimension",
        "numeric_score",
        "written_answer",
    ]
    return df[columns].sort_values(
        ["submitted_at", "question_id"], ascending=[False, True], ignore_index=True
    )
