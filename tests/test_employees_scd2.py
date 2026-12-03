"""Regression for a corrected snapshot inside an already published interval."""

from datetime import date

from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_hr import EMPLOYEES_RAW_SCHEMA
from spark_jobs.silver.transform_employees_scd2 import run


def test_older_correction_preserves_later_snapshots(spark, tmp_path):
    root = str(tmp_path)
    bronze = str(tmp_path / "bronze" / "employees")
    output = str(tmp_path / "silver" / "silver_employees_scd2")

    def snapshot(day, rate):
        return (
            "E1",
            "Alex",
            "Data",
            "Analyst",
            "Mid",
            rate,
            "2024-01-01",
            "2025-01-01",
            "Remote",
            "0",
            None,
            "true",
            None,
            None,
            f"2026-01-{day:02d}",
        )

    def frame(rows):
        return spark.createDataFrame(rows, EMPLOYEES_RAW_SCHEMA).withColumn(
            "_batch_date", F.to_date("snapshot_date")
        )

    frame([snapshot(1, "20"), snapshot(2, "20"), snapshot(3, "20")]).write.format(
        "delta"
    ).partitionBy("_batch_date").save(bronze)
    run(spark, "2026-01-03", root)
    assert spark.read.format("delta").load(output).count() == 1

    frame([snapshot(2, "25")]).write.format("delta").mode("overwrite").option(
        "replaceWhere", "_batch_date = DATE '2026-01-02'"
    ).save(bronze)
    for _ in range(2):
        run(spark, "2026-01-02", root)
        rows = (
            spark.read.format("delta")
            .load(output)
            .orderBy("valid_from")
            .select("valid_from", "valid_to", "hourly_rate_eur", "is_current")
            .collect()
        )
        assert rows == [
            (date(2026, 1, 1), date(2026, 1, 2), 20.0, False),
            (date(2026, 1, 2), date(2026, 1, 3), 25.0, False),
            (date(2026, 1, 3), None, 20.0, True),
        ]
