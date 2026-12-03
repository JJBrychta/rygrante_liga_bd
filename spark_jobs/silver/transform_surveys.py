"""Silver transformation & quarantine for survey responses and exploded answers.

Input (one `batch_date` partition at a time):
- `bronze/employee_surveys`: one row per submission; `answers_raw` is the raw JSON array.
- `bronze/survey_questions`: the 10-question catalog (`scale_min`, `scale_max`).

Output (all partitioned by `_batch_date`, replaced per batch -> idempotent):
- `silver/silver_survey_responses`: one valid row per `survey_id`, with `enps_category`.
- `silver/silver_survey_answers`: one valid row per (`survey_id`, `question_id`).
- `silver_quarantine/survey_responses` and `silver_quarantine/survey_answers`:
  rejected rows with `dq_reasons: array<string>`.
- `dq/dq_audit_results`: hard (ERROR) and soft (WARN) check results.

Rules:
1. Deduplicate by `survey_id`. Tie-breaker: earliest `submitted_at`, then earliest
   `_ingested_at`, then `answers_raw` (alphabetical). A `survey_id` already accepted in an
   earlier batch is also a duplicate. Dropped duplicates go to quarantine, not to /dev/null.
2. `enps_category`: Promoter 9-10, Passive 7-8, Detractor 0-6. Responses whose
   `enps_score` is missing or outside 0-10 are quarantined (they would distort eNPS).
3. `explode()` the 10-element `answers` array and broadcast-join the question catalog.
4. Answers outside `[scale_min, scale_max]` (e.g. -1, 11) are quarantined.
   Each answer is judged on its own: one bad answer does not reject the other nine.
5. Blank/NULL `written_answer` is not an error: it becomes NULL with
   `has_written_comment = false` (tracked as a WARN metric).

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.3, 3.5, 4.2.B.7) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructField, StructType

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

# Shape of one element of the raw `answers` JSON array (docs section 3.3).
ANSWERS_SCHEMA = ArrayType(
    StructType(
        [
            StructField("question_id", StringType()),
            StructField("dimension", StringType()),
            StructField("numeric_score", StringType()),  # validated + cast below
            StructField("written_answer", StringType()),
        ]
    )
)

EXPECTED_ANSWER_COUNT = 10
QUARANTINE_WARN_RATIO = 0.08  # soft check threshold from docs section 4.3
SURVEY_WAVE_PATTERN = r"^SRV-\d{8}-(\d+)-"  # e.g. SRV-20260109-1-0409 -> wave 1
INT_PATTERN = r"^-?\d+$"


def _clean_str(column: str | Column) -> Column:
    """Trim; turn empty strings into NULL."""
    col = F.col(column) if isinstance(column, str) else column
    trimmed = F.trim(col)
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _strict_int(column: str | Column) -> Column:
    """Cast to int only when the text is a whole number ('7.5' or 'abc' -> NULL)."""
    col = _clean_str(column)
    return F.when(col.rlike(INT_PATTERN), col.cast(IntegerType()))


def _reasons(*checks: Column) -> Column:
    """Collect the non-NULL reason strings into `array<string>`."""
    return F.filter(F.array(*checks), lambda reason: reason.isNotNull())


def _replace_partition(df: DataFrame, path: str, batch_date: str) -> None:
    """Overwrite only this `_batch_date` partition, so re-runs never duplicate rows."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = DATE '{batch_date}'")
        .save(path)
    )


def _dq_result(
    run_id: str,
    batch_date: str,
    table_name: str,
    check_name: str,
    severity: str,
    failed: int,
    total: int,
    fail_when: bool,
) -> DQCheckResult:
    if not fail_when:
        status = "PASS"
    else:
        status = "WARN" if severity == "WARN" else "FAIL"
    return DQCheckResult(
        run_id=run_id,
        batch_date=date.fromisoformat(batch_date),
        layer="silver",
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        status=status,
        failed_count=failed,
        total_count=total,
        checked_at=datetime.now(timezone.utc),
    )


def _build_responses(
    bronze_df: DataFrame, earlier_ids: DataFrame, batch_date: str
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Return (all deduped responses with parsed answers, valid responses, quarantine)."""
    parsed = (
        bronze_df.withColumn("survey_id", _clean_str("survey_id"))
        .withColumn("emp_id", _clean_str("emp_id"))
        .withColumn("submitted_at_ts", F.to_timestamp(_clean_str("submitted_at")))
        .withColumn("enps_score_int", _strict_int("enps_score"))
        .withColumn("answers", F.from_json("answers_raw", ANSWERS_SCHEMA))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    # 1. Deduplicate by survey_id with a deterministic tie-breaker.
    dedup_window = Window.partitionBy("survey_id").orderBy(
        F.col("submitted_at_ts").asc_nulls_last(),
        F.col("_ingested_at").asc(),
        F.col("answers_raw").asc(),
    )
    ranked = parsed.withColumn("_rn", F.row_number().over(dedup_window)).join(
        earlier_ids.withColumn("_seen_before", F.lit(True)), on="survey_id", how="left"
    )
    is_duplicate = F.col("survey_id").isNotNull() & (
        (F.col("_rn") > 1) | F.col("_seen_before").isNotNull()
    )

    # 2. Response-level rules (+ duplicates) -> dq_reasons.
    evaluated = ranked.withColumn(
        "dq_reasons",
        _reasons(
            F.when(is_duplicate, F.lit("duplicate_survey_id")),
            F.when(F.col("survey_id").isNull(), F.lit("missing_survey_id")),
            F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
            F.when(F.col("submitted_at_ts").isNull(), F.lit("invalid_submitted_at")),
            F.when(F.col("enps_score_int").isNull(), F.lit("invalid_enps_score")),
            F.when(~F.col("enps_score_int").between(0, 10), F.lit("enps_score_out_of_range")),
            F.when(F.col("answers").isNull(), F.lit("invalid_answers_payload")),
        ),
    ).drop("_rn", "_seen_before")

    quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
        "survey_id",
        "emp_id",
        "submitted_at",
        "enps_score",
        "overall_comment",
        "answers_raw",
        "_source_file",
        "_ingested_at",
        "dq_reasons",
        "_batch_date",
    )

    # Rows kept for answer-level processing: clean responses, plus responses rejected
    # ONLY for their eNPS score (their 9 driver answers are still usable).
    enps_only = F.forall(
        "dq_reasons", lambda r: r.isin("invalid_enps_score", "enps_score_out_of_range")
    )
    unique_rows = evaluated.filter(enps_only).withColumn(
        "survey_wave", F.regexp_extract("survey_id", SURVEY_WAVE_PATTERN, 1)
    )
    unique_rows = unique_rows.withColumn(
        "survey_wave",
        F.when(F.col("survey_wave") != "", F.col("survey_wave").cast(IntegerType())),
    )

    valid = (
        unique_rows.filter(F.size("dq_reasons") == 0)
        .withColumn(
            "enps_category",
            F.when(F.col("enps_score_int") >= 9, "Promoter")
            .when(F.col("enps_score_int") >= 7, "Passive")
            .otherwise("Detractor"),
        )
        .withColumn("overall_comment", _clean_str("overall_comment"))
        .select(
            "survey_id",
            "emp_id",
            "survey_wave",
            F.col("submitted_at_ts").alias("submitted_at"),
            F.to_date("submitted_at_ts").alias("submitted_date"),
            F.col("enps_score_int").alias("enps_score"),
            "enps_category",
            "overall_comment",
            F.col("overall_comment").isNotNull().alias("has_overall_comment"),
            F.size("answers").alias("answer_count"),
            "_source_file",
            F.current_timestamp().alias("_silver_updated_at"),
            "_batch_date",
        )
    )
    return unique_rows, valid, quarantine


def _build_answers(unique_rows: DataFrame, questions: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Explode answers, join the catalog, split into (valid, quarantine)."""
    # 3. One row per answer. posexplode keeps the position (1..10) for traceability.
    exploded = unique_rows.select(
        "survey_id",
        "emp_id",
        "survey_wave",
        F.col("submitted_at_ts").alias("submitted_at"),
        "_batch_date",
        F.posexplode("answers").alias("answer_pos", "a"),
    ).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "submitted_at",
        (F.col("answer_pos") + 1).alias("answer_position"),
        _clean_str("a.question_id").alias("question_id"),
        _clean_str("a.dimension").alias("answer_dimension"),
        F.col("a.numeric_score").alias("numeric_score_raw"),
        _strict_int("a.numeric_score").alias("numeric_score"),
        _clean_str("a.written_answer").alias("written_answer"),
        "_batch_date",
    )

    # Catalog has 10 rows -> broadcast it so the join never shuffles the answers.
    catalog = F.broadcast(
        questions.select(
            "question_id",
            F.col("dimension"),
            F.col("scale_min").cast(IntegerType()).alias("scale_min"),
            F.col("scale_max").cast(IntegerType()).alias("scale_max"),
        )
    )
    joined = exploded.join(catalog, on="question_id", how="left")

    # 4. Answer-level rules.
    known_question = F.col("scale_min").isNotNull()
    evaluated = joined.withColumn(
        "dq_reasons",
        _reasons(
            F.when(~known_question, F.lit("unknown_question_id")),
            F.when(F.col("numeric_score").isNull(), F.lit("invalid_numeric_score")),
            F.when(
                known_question
                & ~F.col("numeric_score").between(F.col("scale_min"), F.col("scale_max")),
                F.lit("score_out_of_range"),
            ),
            F.when(
                known_question & (F.col("answer_dimension") != F.col("dimension")),
                F.lit("dimension_mismatch"),
            ),
        ),
    ).withColumn(
        # 5. Blank/NULL comments are a flag, not an error.
        "has_written_comment",
        F.col("written_answer").isNotNull(),
    )

    quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
        "survey_id",
        "emp_id",
        "question_id",
        "answer_position",
        "answer_dimension",
        "numeric_score_raw",
        "scale_min",
        "scale_max",
        "written_answer",
        "dq_reasons",
        "_batch_date",
    )
    valid = evaluated.filter(F.size("dq_reasons") == 0).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "submitted_at",
        "question_id",
        "dimension",
        "answer_position",
        "numeric_score",
        "scale_min",
        "scale_max",
        "written_answer",
        "has_written_comment",
        F.current_timestamp().alias("_silver_updated_at"),
        "_batch_date",
    )
    return valid, quarantine


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build `silver_survey_responses` and `silver_survey_answers` for one `batch_date`."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(lakehouse, "bronze", "employee_surveys")
    questions_path = join_path(lakehouse, "bronze", "survey_questions")
    responses_path = join_path(lakehouse, "silver", "silver_survey_responses")
    answers_path = join_path(lakehouse, "silver", "silver_survey_answers")
    q_responses_path = join_path(lakehouse, "silver_quarantine", "survey_responses")
    q_answers_path = join_path(lakehouse, "silver_quarantine", "survey_answers")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    # Surveys only arrive on wave days. No Bronze table yet -> nothing to do.
    if not DeltaTable.isDeltaTable(spark, bronze_path):
        print(f"No bronze/employee_surveys table yet; skipping batch_date={batch_date}.")
        return {}

    bronze_df = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    questions = spark.read.format("delta").load(questions_path)

    # survey_ids accepted by EARLIER batches count as duplicates too.
    if DeltaTable.isDeltaTable(spark, responses_path):
        earlier_ids = (
            spark.read.format("delta")
            .load(responses_path)
            .filter(F.col("_batch_date") < F.to_date(F.lit(batch_date)))
            .select("survey_id")
            .distinct()
        )
    else:
        earlier_ids = spark.createDataFrame([], "survey_id string")

    unique_rows, responses, q_responses = _build_responses(bronze_df, earlier_ids, batch_date)
    answers, q_answers = _build_answers(unique_rows, questions)

    # Write. Even an empty batch replaces its partition, so a re-run is always exact.
    _replace_partition(responses, responses_path, batch_date)
    _replace_partition(q_responses, q_responses_path, batch_date)
    _replace_partition(answers, answers_path, batch_date)
    _replace_partition(q_answers, q_answers_path, batch_date)

    # Count from the written tables (one read each instead of recomputing the plan).
    def _count(path: str) -> int:
        return (
            spark.read.format("delta")
            .load(path)
            .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
            .count()
        )

    written = (
        spark.read.format("delta")
        .load(responses_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    stats = {
        "bronze_rows": bronze_df.count(),
        "responses": _count(responses_path),
        "responses_quarantined": _count(q_responses_path),
        "answers": _count(answers_path),
        "answers_quarantined": _count(q_answers_path),
        "duplicate_ids": written.count() - written.select("survey_id").distinct().count(),
        "null_ids": written.filter(F.col("survey_id").isNull()).count(),
        "missing_comments": spark.read.format("delta")
        .load(answers_path)
        .filter(
            (F.col("_batch_date") == F.to_date(F.lit(batch_date))) & ~F.col("has_written_comment")
        )
        .count(),
    }
    total_answers = stats["answers"] + stats["answers_quarantined"]

    results = [
        # Hard checks: the Silver key must be present and unique.
        _dq_result(
            resolved_run_id,
            batch_date,
            "silver_survey_responses",
            "not_null_survey_id",
            "ERROR",
            stats["null_ids"],
            stats["responses"],
            stats["null_ids"] > 0,
        ),
        _dq_result(
            resolved_run_id,
            batch_date,
            "silver_survey_responses",
            "unique_survey_id",
            "ERROR",
            stats["duplicate_ids"],
            stats["responses"],
            stats["duplicate_ids"] > 0,
        ),
        # Soft checks: log, keep going.
        _dq_result(
            resolved_run_id,
            batch_date,
            "silver_survey_answers",
            "quarantine_ratio_le_8pct",
            "WARN",
            stats["answers_quarantined"],
            total_answers,
            total_answers > 0
            and stats["answers_quarantined"] / total_answers > QUARANTINE_WARN_RATIO,
        ),
        _dq_result(
            resolved_run_id,
            batch_date,
            "silver_survey_answers",
            "missing_written_comment",
            "WARN",
            stats["missing_comments"],
            stats["answers"],
            stats["missing_comments"] > 0,
        ),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build silver_survey_responses and silver_survey_answers."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        stats = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"Silver surveys for batch_date={args.batch_date}: {stats}")
    finally:
        spark.stop()
