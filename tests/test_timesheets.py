"""Timesheet deduplication, employee validity boundaries and daily Delta replacement."""

from datetime import date

from pyspark.sql import functions as F

from spark_jobs.silver.transform_timesheets import run


def test_daily_timesheets_and_corrected_backfill(spark, tmp_path):
    root = str(tmp_path)
    bronze = str(tmp_path / "bronze/timesheets")
    silver = str(tmp_path / "silver/silver_timesheets")
    quarantine = str(tmp_path / "silver_quarantine/timesheets")
    audit = str(tmp_path / "dq/dq_audit_results")
    first, second = date(2026, 1, 1), date(2026, 1, 2)
    emp_schema = (
        "emp_id string, valid_from date, valid_to date, termination_date date, "
        "_processed_through date"
    )
    spark.createDataFrame(
        [
            ("A", first, second, None, second),
            ("A", second, None, second, second),
            ("B", first, None, None, second),
        ],
        emp_schema,
    ).write.format("delta").save(str(tmp_path / "silver/silver_employees_scd2"))

    def frame(records):
        schema = "ts_id string, emp_id string, project_id string, work_date date, hours double"
        return (
            spark.createDataFrame(records, schema)
            .withColumn("_batch_date", F.col("work_date"))
            .withColumn("_source_file", F.lit("test.parquet"))
            .withColumn("_ingested_at", F.lit("2026-01-03").cast("timestamp"))
        )

    records = [("ok", "A", "P", first, h) for h in (5.0, 3.0, 3.0, -1.0)] + [
        ("boundary", "B", "P", second, 24.0),
        ("bad", "A", None, second, 25.0),
        ("zero", "B", "P", second, 0.0),
        ("orphan", "C", "P", second, 2.0),
        (None, "B", "P", second, 1.0),
        (None, "B", "P", second, 2.0),
    ]
    frame(records).write.format("delta").partitionBy("_batch_date").save(bronze)
    for day in (first, second, second):
        run(spark, day.isoformat(), root)

    def read(path):
        return spark.read.format("delta").load(path)

    assert {(r.ts_id, r.hours) for r in read(silver).collect()} == {("ok", 3), ("boundary", 24)}
    rejected = read(quarantine).collect()
    assert len(rejected) == 5
    reasons = {r.ts_id: set(r.dq_reasons) for r in rejected}
    assert reasons == {
        "bad": {"missing_project_id", "invalid_hours", "post_termination"},
        "zero": {"invalid_hours"},
        "orphan": {"missing_employee_version"},
        None: {"missing_ts_id"},
    }
    metrics = read(audit).where(F.col("batch_date") == second).collect()
    duplicates = (
        read(audit)
        .where(F.col("check_name") == "duplicate_rate")
        .select("batch_date", "status", "failed_count", "total_count")
        .orderBy("batch_date")
        .collect()
    )
    assert duplicates == [(first, "WARN", 3, 4), (second, "PASS", 0, 6)]
    assert len(metrics) == 5
    warnings = {r.check_name: r.failed_count for r in metrics if r.status == "WARN"}
    assert warnings == {"quarantine_ratio": 5, "zombie_timesheet_count": 1}

    # Correct all rejects on day two. An empty replacement must clear stale quarantine rows.
    frame([("boundary", "B", "P", second, 24.0)]).write.format("delta").mode("overwrite").option(
        "replaceWhere", "_batch_date = DATE '2026-01-02'"
    ).save(bronze)
    run(spark, second.isoformat(), root)
    assert read(quarantine).isEmpty()
    assert read(silver).count() == 2
    assert (
        read(audit).where((F.col("batch_date") == second) & (F.col("status") != "PASS")).isEmpty()
    )
