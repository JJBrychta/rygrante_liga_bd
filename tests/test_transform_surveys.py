"""Unit tests for the Silver survey transformation (`silver_survey_responses` / `_answers`)."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import functions as F

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_surveys import run

DIMENSIONS = [
    "enps",
    "work_life_balance",
    "compensation_fairness",
    "manager_support",
    "career_growth",
    "role_clarity",
    "team_collaboration",
    "tools_and_processes",
    "leadership_vision",
    "recognition",
]


def _answers(enps: int, overrides: dict[str, object] | None = None, blank_q: str = "") -> str:
    """10 answers as the raw JSON string Bronze stores in `answers_raw`."""
    overrides = overrides or {}
    out = []
    for i, dim in enumerate(DIMENSIONS, start=1):
        qid = f"Q{i:02d}"
        score = enps if qid == "Q01" else 3
        out.append(
            {
                "question_id": qid,
                "dimension": dim,
                "numeric_score": overrides.get(qid, score),
                "written_answer": "" if qid == blank_q else f"comment {qid}",
            }
        )
    return json.dumps(out)


def _survey(survey_id: str, emp_id: str, enps: int, **kw: object) -> tuple:
    return (
        survey_id,
        emp_id,
        "2026-01-09T08:00:00Z",
        str(enps),
        "overall",
        _answers(enps, **kw),  # type: ignore[arg-type]
    )


def _write_bronze(spark, lakehouse: Path, batch_date: str, rows: list[tuple]) -> None:
    cols = ["survey_id", "emp_id", "submitted_at", "enps_score", "overall_comment", "answers_raw"]
    (
        spark.createDataFrame(rows, cols)
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(f"date={batch_date}/part-000.jsonl"))
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .save(join_path(str(lakehouse), "bronze", "employee_surveys"))
    )


def _write_questions(spark, lakehouse: Path) -> None:
    rows = [
        (f"Q{i:02d}", dim, 0 if i == 1 else 1, 10 if i == 1 else 5, "prompt")
        for i, dim in enumerate(DIMENSIONS, start=1)
    ]
    cols = "question_id string, dimension string, scale_min int, scale_max int, prompt_text string"
    spark.createDataFrame(rows, cols).write.format("delta").mode("overwrite").save(
        join_path(str(lakehouse), "bronze", "survey_questions")
    )


def _read(spark, lakehouse: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), *parts))


def test_transform_surveys_rules_and_idempotency(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_questions(spark, lakehouse)
    day1 = [
        _survey("SRV-20260109-1-0001", "EMP_0001", 9, blank_q="Q05"),  # Promoter, 1 blank
        _survey("SRV-20260109-1-0001", "EMP_0001", 9, blank_q="Q05"),  # exact duplicate
        _survey("SRV-20260109-1-0002", "EMP_0002", 11),  # eNPS out of range
        _survey("SRV-20260109-1-0003", "EMP_0003", 3, overrides={"Q02": -1}),  # bad answer
        _survey("SRV-20260109-1-0004", "EMP_0004", 7),  # Passive
    ]
    _write_bronze(spark, lakehouse, "2026-01-09", day1)

    for _ in range(2):  # re-running the same batch must give identical results
        run(spark, "2026-01-09", str(lakehouse), run_id="test")

    responses = _read(spark, lakehouse, "silver", "silver_survey_responses")
    q_responses = _read(spark, lakehouse, "silver_quarantine", "survey_responses")
    answers = _read(spark, lakehouse, "silver", "silver_survey_answers")
    q_answers = _read(spark, lakehouse, "silver_quarantine", "survey_answers")

    # 1. Dedup: 4 distinct ids, 0002 rejected for eNPS -> 3 valid, unique responses.
    assert responses.count() == 3
    assert responses.select("survey_id").distinct().count() == 3

    # 2. enps_category bands + survey_wave parsed from the id.
    cats = {r.survey_id: r.enps_category for r in responses.collect()}
    assert cats == {
        "SRV-20260109-1-0001": "Promoter",
        "SRV-20260109-1-0003": "Detractor",
        "SRV-20260109-1-0004": "Passive",
    }
    assert {r.survey_wave for r in responses.collect()} == {1}

    # 3. Response quarantine: the duplicate and the out-of-range eNPS, with reasons.
    reasons = {tuple(r.dq_reasons) for r in q_responses.collect()}
    assert reasons == {("duplicate_survey_id",), ("enps_score_out_of_range",)}

    # 4. Answers: 4 surveys x 10 = 40 exploded; 0002's Q01=11 and 0003's Q02=-1 rejected.
    assert answers.count() + q_answers.count() == 40
    bad = {(r.survey_id, r.question_id): list(r.dq_reasons) for r in q_answers.collect()}
    assert bad == {
        ("SRV-20260109-1-0002", "Q01"): ["score_out_of_range"],
        ("SRV-20260109-1-0003", "Q02"): ["score_out_of_range"],
    }
    assert answers.filter("numeric_score < scale_min OR numeric_score > scale_max").count() == 0

    # 5. Blank written_answer -> NULL + has_written_comment = false (not quarantined).
    blank = answers.filter("survey_id = 'SRV-20260109-1-0001' AND question_id = 'Q05'").first()
    assert blank["written_answer"] is None
    assert blank["has_written_comment"] is False
    assert answers.filter(~F.col("has_written_comment")).count() == 1

    # 6. A survey_id already accepted in an earlier batch is a duplicate in a later one.
    _write_bronze(spark, lakehouse, "2026-01-10", [day1[0]])
    run(spark, "2026-01-10", str(lakehouse), run_id="test")
    day2 = _read(spark, lakehouse, "silver_quarantine", "survey_responses").filter(
        "_batch_date = DATE '2026-01-10'"
    )
    assert [list(r.dq_reasons) for r in day2.collect()] == [["duplicate_survey_id"]]
    assert _read(spark, lakehouse, "silver", "silver_survey_responses").count() == 3
