"""Gold mart `gold_client_engagement`: daily CRM activity per client and event type.

Grain: `(client_id, client_tier, event_type, event_date)`, from `silver_crm_events`
(deduplicated, typed payload columns, already enriched with `client_tier`).
- `event_count`
- `avg_api_latency_ms`: average `api_latency_ms` of `api_call` events (NULL for other types)
- `critical_ticket_count`: `support_ticket` events with severity `critical`
- `pipeline_arr_delta_eur`: sum of `renewal_arr_delta_eur` of `contract_renewal` events

`VIP_CORP_001` is ~45 % of all events. The aggregation is a plain `groupBy`, which Spark
pre-aggregates on every executor before the shuffle, so the hot key never sends 45 % of
the raw rows to one task (the skewed join itself is handled in Silver with a broadcast).

DQ: unique grain key, `event_count > 0`, latency and ticket counts never negative.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_in_range, check_unique_key
from dq.framework import check_not_null
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.gold.common import publish, read_silver

TABLE = "gold_client_engagement"
GRAIN = ["client_id", "client_tier", "event_type", "event_date"]


def build(events: DataFrame) -> DataFrame:
    return events.groupBy(*GRAIN).agg(
        F.count("*").alias("event_count"),
        F.round(F.avg("api_latency_ms"), 1).alias("avg_api_latency_ms"),
        F.count(F.when(F.col("is_critical_ticket"), 1)).alias("critical_ticket_count"),
        F.round(F.coalesce(F.sum("renewal_arr_delta_eur"), F.lit(0.0)), 2).alias(
            "pipeline_arr_delta_eur"
        ),
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_client_engagement` from `silver_crm_events`."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    scope = {
        "run_id": run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}",
        "batch_date": batch_date,
        "layer": "gold",
        "table_name": TABLE,
    }
    gold = build(read_silver(spark, lakehouse, "silver_crm_events")).cache()
    try:
        results = [
            check_unique_key(gold, GRAIN, **scope),
            check_not_null(gold, "client_tier", **scope),
            check_in_range(gold, "event_count", 1, float("inf"), **scope),
            check_in_range(gold, "avg_api_latency_ms", 0, float("inf"), **scope),
        ]
        publish(spark, gold, lakehouse, TABLE, results)
    finally:
        gold.unpersist()
    return gold


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-build-client-engagement")
    try:
        df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(f"gold/{TABLE}: {df.count()} rows for batch_date={args.batch_date}")
    finally:
        spark.stop()
