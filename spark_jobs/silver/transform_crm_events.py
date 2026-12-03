"""Silver transformation & quarantine for `crm_events`, with explicit skew handling.

Input (one `batch_date` partition at a time):
- `bronze/crm_events`: one row per event; `payload_raw` is the raw polymorphic JSON.
- `silver/silver_clients`: the client dimension (~hundreds of rows).

Output (partitioned by `_batch_date`, replaced per batch -> idempotent):
- `silver/silver_crm_events`: one valid row per `event_id`, `event_ts` as UTC TIMESTAMP,
  typed payload columns per `event_type`, enriched with `client_name` / `client_tier`.
  `payload_raw` is kept so no attribute is ever lost.
- `silver_quarantine/crm_events`: rejected rows with `dq_reasons: array<string>`.
- `dq/dq_audit_results`: hard (ERROR) and soft (WARN) check results.

Rules:
1. Deduplicate by `event_id`. Tie-breaker: earliest `event_ts`, then earliest
   `_ingested_at`, then `payload_raw` (alphabetical). An `event_id` already accepted in an
   earlier batch is also a duplicate. Duplicates go to quarantine.
2. Quarantine: missing ids, unparseable timestamp, unknown `event_type`, unreadable
   payload, payload missing a field its `event_type` must have, unknown `client_id`.
3. Payload columns are typed and prefixed per variant (`page_*`, `ticket_*`,
   `renewal_*`, `api_*`, `meeting_*`); they are NULL for the other event types.

Skew strategy (docs section 3.1: `VIP_CORP_001` is ~45% of all events):
- `broadcast` (default): `silver_clients` is tiny, so it is shipped to every executor
  (`F.broadcast`). The 45% key never goes through a shuffle, so no task gets 45% of the
  data. AQE stays on as a safety net.
- `shuffle` (baseline, for Spark UI evidence only): broadcast and AQE are switched off and
  a sort-merge join is forced. All `VIP_CORP_001` rows hash to one shuffle partition, so
  one task does ~45% of the join work. Compare both runs in the History Server
  (`http://localhost:18080`, stage -> task duration / shuffle read max vs. median).

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.1, 4.2.B.6) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

SKEWED_CLIENT_ID = "VIP_CORP_001"
QUARANTINE_WARN_RATIO = 0.08  # soft check threshold from docs section 4.3
SKEW_WARN_SHARE = 0.40  # log a WARN when one client owns more than 40% of a batch
JOIN_STRATEGIES = ("broadcast", "shuffle")

# Every attribute any variant can have. Fields a variant does not use stay NULL.
PAYLOAD_SCHEMA = StructType(
    [
        # page_view
        StructField("path", StringType()),
        StructField("referrer", StringType()),
        StructField("duration_sec", IntegerType()),
        StructField("device", StringType()),
        # support_ticket
        StructField("ticket_id", StringType()),
        StructField("severity", StringType()),
        StructField("module", StringType()),
        StructField("sla_hours", IntegerType()),
        # contract_renewal
        StructField("opportunity_id", StringType()),
        StructField("stage", StringType()),
        StructField("arr_delta_eur", DoubleType()),
        StructField("probability", DoubleType()),
        # api_call
        StructField("endpoint", StringType()),
        StructField("status_code", IntegerType()),
        StructField("latency_ms", IntegerType()),
        StructField("region", StringType()),
        # meeting_logged
        StructField("meeting_type", StringType()),
        StructField("attendees_count", IntegerType()),
        StructField("outcome", StringType()),
        StructField("next_step_days", IntegerType()),
    ]
)

# event_type -> {payload field: Silver column}. Also the list of required fields.
PAYLOAD_COLUMNS: dict[str, dict[str, str]] = {
    "page_view": {
        "path": "page_path",
        "referrer": "page_referrer",
        "duration_sec": "page_duration_sec",
        "device": "page_device",
    },
    "support_ticket": {
        "ticket_id": "ticket_id",
        "severity": "ticket_severity",
        "module": "ticket_module",
        "sla_hours": "ticket_sla_hours",
    },
    "contract_renewal": {
        "opportunity_id": "renewal_opportunity_id",
        "stage": "renewal_stage",
        "arr_delta_eur": "renewal_arr_delta_eur",
        "probability": "renewal_probability",
    },
    "api_call": {
        "endpoint": "api_endpoint",
        "status_code": "api_status_code",
        "latency_ms": "api_latency_ms",
        "region": "api_region",
    },
    "meeting_logged": {
        "meeting_type": "meeting_type",
        "attendees_count": "meeting_attendees_count",
        "outcome": "meeting_outcome",
        "next_step_days": "meeting_next_step_days",
    },
}
EVENT_TYPES = tuple(PAYLOAD_COLUMNS)


def _clean_str(column: str | Column) -> Column:
    """Trim; turn empty strings into NULL."""
    col = F.col(column) if isinstance(column, str) else column
    trimmed = F.trim(col)
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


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
        table_name="silver_crm_events",
        check_name=check_name,
        severity=severity,
        status=status,
        failed_count=failed,
        total_count=total,
        checked_at=datetime.now(timezone.utc),
    )


def _payload_missing_field() -> Column:
    """True when the payload lacks a field its own `event_type` must have."""
    missing = F.lit(False)
    for event_type, fields in PAYLOAD_COLUMNS.items():
        any_null = F.lit(False)
        for field in fields:
            any_null = any_null | F.col(f"payload.{field}").isNull()
        missing = F.when(F.col("event_type") == event_type, any_null).otherwise(missing)
    return missing


def _typed_payload_columns() -> list[Column]:
    """One typed column per payload attribute, filled only for its own `event_type`."""
    return [
        F.when(F.col("event_type") == event_type, F.col(f"payload.{field}")).alias(column)
        for event_type, fields in PAYLOAD_COLUMNS.items()
        for field, column in fields.items()
    ]


def _join_clients(events: DataFrame, clients: DataFrame, strategy: str) -> DataFrame:
    """Left-join the client dimension with the chosen skew strategy."""
    if strategy == "broadcast":
        return events.join(F.broadcast(clients), "client_id", "left")
    # Baseline: a plain sort-merge join, so the hot key lands in one shuffle partition.
    return events.join(clients.hint("merge"), "client_id", "left")


def build(
    bronze_df: DataFrame,
    clients: DataFrame,
    earlier_ids: DataFrame,
    strategy: str = "broadcast",
) -> tuple[DataFrame, DataFrame]:
    """Return (valid, quarantine) DataFrames for one Bronze batch."""
    clients = clients.select(
        "client_id",
        F.col("client_name"),
        F.col("tier").alias("client_tier"),
    )
    parsed = (
        bronze_df.withColumn("event_id", _clean_str("event_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("event_type", F.lower(_clean_str("event_type")))
        .withColumn("event_ts", F.to_timestamp(_clean_str("timestamp")))
        # from_json turns broken JSON into an all-NULL struct (not NULL), so validity is
        # checked separately: the raw text must parse and be a JSON object.
        .withColumn(
            "_payload_ok",
            F.get_json_object("payload_raw", "$").isNotNull()
            & F.trim("payload_raw").startswith("{"),
        )
        .withColumn("payload", F.from_json("payload_raw", PAYLOAD_SCHEMA))
    )

    # Step 1: deterministic dedup + duplicates of earlier batches.
    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("event_ts").asc_nulls_last(),
        F.col("_ingested_at").asc(),
        F.col("payload_raw").asc(),
    )
    seen = earlier_ids.select("event_id", F.lit(True).alias("_seen_before"))
    ranked = parsed.withColumn("_rn", F.row_number().over(dedup_window)).join(
        seen, "event_id", "left"
    )

    # Step 2: enrich with the skew strategy, then judge each row.
    enriched = _join_clients(ranked, clients, strategy)
    evaluated = enriched.withColumn(
        "dq_reasons",
        _reasons(
            F.when(
                F.col("event_id").isNotNull()
                & ((F.col("_rn") > 1) | F.col("_seen_before").isNotNull()),
                F.lit("duplicate_event_id"),
            ),
            F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
            F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
            F.when(
                F.col("client_id").isNotNull() & F.col("client_tier").isNull(),
                F.lit("unknown_client_id"),
            ),
            F.when(F.col("event_ts").isNull(), F.lit("invalid_timestamp")),
            F.when(
                F.col("event_type").isNull() | ~F.col("event_type").isin(*EVENT_TYPES),
                F.lit("invalid_event_type"),
            ),
            F.when(~F.col("_payload_ok"), F.lit("invalid_payload")),
            F.when(
                F.col("_payload_ok") & _payload_missing_field(),
                F.lit("payload_missing_field"),
            ),
        ),
    )

    quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
        "event_id",
        "client_id",
        "event_type",
        "timestamp",
        "payload_raw",
        "_source_file",
        "_ingested_at",
        "dq_reasons",
        "_batch_date",
    )

    valid = evaluated.filter(F.size("dq_reasons") == 0).select(
        "event_id",
        "client_id",
        "client_name",
        "client_tier",
        "event_type",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        *_typed_payload_columns(),
        (
            (F.col("event_type") == "support_ticket") & (F.col("payload.severity") == "critical")
        ).alias("is_critical_ticket"),
        "payload_raw",
        "_source_file",
        F.current_timestamp().alias("_silver_updated_at"),
        "_batch_date",
    )
    return valid, quarantine


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    join_strategy: str = "broadcast",
) -> dict[str, int]:
    """Build `silver/silver_crm_events` for one `batch_date` with skew mitigation."""
    if join_strategy not in JOIN_STRATEGIES:
        raise ValueError(f"join_strategy must be one of {JOIN_STRATEGIES}, got {join_strategy!r}")

    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(lakehouse, "bronze", "crm_events")
    clients_path = join_path(lakehouse, "silver", "silver_clients")
    silver_path = join_path(lakehouse, "silver", "silver_crm_events")
    quarantine_path = join_path(lakehouse, "silver_quarantine", "crm_events")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    if join_strategy == "shuffle":
        # Baseline only: no broadcast, no AQE skew split -> the skew is fully visible.
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
    else:
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

    batch = F.to_date(F.lit(batch_date))
    bronze_df = spark.read.format("delta").load(bronze_path).filter(F.col("_batch_date") == batch)
    clients = spark.read.format("delta").load(clients_path)

    if DeltaTable.isDeltaTable(spark, silver_path):
        earlier_ids = (
            spark.read.format("delta")
            .load(silver_path)
            .filter(F.col("_batch_date") < batch)
            .select("event_id")
            .distinct()
        )
    else:
        earlier_ids = spark.createDataFrame([], "event_id string")

    valid, quarantine = build(bronze_df, clients, earlier_ids, join_strategy)

    # Write. Even an empty batch replaces its partition, so a re-run is always exact.
    _replace_partition(valid, silver_path, batch_date)
    _replace_partition(quarantine, quarantine_path, batch_date)

    written = spark.read.format("delta").load(silver_path).filter(F.col("_batch_date") == batch)
    stats = {
        "bronze_rows": bronze_df.count(),
        "events": written.count(),
        "events_quarantined": spark.read.format("delta")
        .load(quarantine_path)
        .filter(F.col("_batch_date") == batch)
        .count(),
        "null_ids": written.filter(F.col("event_id").isNull()).count(),
        "skewed_client_events": written.filter(F.col("client_id") == SKEWED_CLIENT_ID).count(),
    }
    stats["duplicate_ids"] = stats["events"] - written.select("event_id").distinct().count()
    total = stats["events"] + stats["events_quarantined"]

    results = [
        # Hard checks: key present + unique; crm_events is mandatory, so Bronze must have rows.
        _dq_result(
            resolved_run_id,
            batch_date,
            "not_null_event_id",
            "ERROR",
            stats["null_ids"],
            stats["events"],
            stats["null_ids"] > 0,
        ),
        _dq_result(
            resolved_run_id,
            batch_date,
            "unique_event_id",
            "ERROR",
            stats["duplicate_ids"],
            stats["events"],
            stats["duplicate_ids"] > 0,
        ),
        _dq_result(
            resolved_run_id,
            batch_date,
            "non_empty_bronze_partition",
            "ERROR",
            int(stats["bronze_rows"] == 0),
            1,
            stats["bronze_rows"] == 0,
        ),
        # Soft checks: log, keep going.
        _dq_result(
            resolved_run_id,
            batch_date,
            "quarantine_ratio_le_8pct",
            "WARN",
            stats["events_quarantined"],
            total,
            total > 0 and stats["events_quarantined"] / total > QUARANTINE_WARN_RATIO,
        ),
        _dq_result(
            resolved_run_id,
            batch_date,
            f"skew_share_{SKEWED_CLIENT_ID}_le_40pct",
            "WARN",
            stats["skewed_client_events"],
            stats["events"],
            stats["events"] > 0
            and stats["skewed_client_events"] / stats["events"] > SKEW_WARN_SHARE,
        ),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--join-strategy",
        choices=JOIN_STRATEGIES,
        default="broadcast",
        help="broadcast = skew-safe (default); shuffle = skewed baseline for Spark UI evidence.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session(f"silver-transform-crm-events-{args.join_strategy}")
    try:
        stats = run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.join_strategy)
        print(f"Silver crm_events for batch_date={args.batch_date}: {stats}")
    finally:
        spark.stop()
