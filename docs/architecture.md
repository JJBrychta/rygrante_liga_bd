# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

<!-- TODO: Document your Delta Lake directory structure, partitioning keys, and idempotent write strategy (e.g., overwrite vs. replaceWhere / Delta MERGE / delete+append by _batch_date). -->

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | <!-- TODO: e.g. replaceWhere or delete + append --> |
| **Silver** | `lakehouse/silver/<table>` | <!-- TODO --> | <!-- TODO --> |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delete `_batch_date` + append |
| **Gold** | `lakehouse/gold/<table>` | <!-- TODO --> | <!-- TODO --> |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

Validity uses half-open intervals `[valid_from, valid_to)`. The first observed snapshot starts an employee's history. A change in department, role, hourly rate, active status, termination date, or churn type opens a version on that snapshot date and closes the previous version. Consecutive identical tracked states collapse into one row carrying the opening snapshot's attributes. The latest version has `valid_to IS NULL` and `is_current = true`, including for departed employees.

Each run rebuilds from Bronze through the later of the requested date and the published `_processed_through` date. This preserves subsequent history on backfills, including days with no changes. Invalid snapshots and ambiguous duplicate employee/day keys go to `silver_quarantine/employees` with their original payload and reasons. A point-in-time labor cost join uses:

```sql
ts.emp_id = emp.emp_id
AND ts.work_date >= emp.valid_from
AND (emp.valid_to IS NULL OR ts.work_date < emp.valid_to)
```

---

## 4. Near-Duplicate Tie-Breaker Policy

<!-- TODO: Document your deterministic tie-breaker rule (`Window.partitionBy(id).orderBy(...)`) for resolving exact and near-duplicates in `timesheets` (`ts_id`), `expenses` (`exp_id`), and `employee_surveys` (`survey_id`). Explain why it is deterministic across re-runs. -->

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | Within the daily batch, prefer hours in (0, 24], then sort ascending by hours, employee, project, work date, source file and ingestion time, with nulls last. | Timesheet IDs are date-specific. Business fields resolve near-duplicates before ingestion metadata. Validate the selected row against the employee version effective on its work date. |
| `expenses` | `exp_id` | <!-- TODO --> | <!-- TODO --> |
| `employee_surveys` | `survey_id` | <!-- TODO --> | <!-- TODO --> |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

**Job:** `spark_jobs/silver/transform_crm_events.py` joins every event to `silver_clients` (to add `client_name`, `client_tier`). Measured on batch `2026-01-14` (3,161 events, 1,434 = 45.4% from `VIP_CORP_001`), Spark 3.5.5 standalone, `spark.sql.shuffle.partitions = 8`. Both runs are kept in the History Server (`app-20261203130251-0049` = baseline, `app-20261203130348-0050` = optimized).

1. **Baseline (skewed).** Run with `--join-strategy shuffle`: `spark.sql.autoBroadcastJoinThreshold = -1`, `spark.sql.adaptive.enabled = false`, join hint `merge`. Spark plans a `SortMergeJoin`, so both sides are hash-partitioned on `client_id`. Every `VIP_CORP_001` row hashes to the same partition: in the join stage (stage 18) task 4 reads **1,675 rows / 164.8 KiB** while the median task reads **263 rows / 27.2 KiB** (6.4× more rows). On the full 200-day dataset that one task would grow to ~45% of all events while the other 7 tasks sit idle: a classic long-tail straggler.
2. **Mitigation: Broadcast Hash Join (default, `--join-strategy broadcast`).** `silver_clients` is a small dimension (hundreds of rows, a few KiB), so the job wraps it in `F.broadcast(...)`. Each executor gets a full copy and joins its own slice of events locally: there is **no shuffle on `client_id` at all**, so the hot key can never pile up in one task. AQE stays on (`spark.sql.adaptive.enabled = true`, `spark.sql.adaptive.skewJoin.enabled = true`) as a safety net for the remaining shuffle (the `event_id` dedup window), which AQE coalesced into 1 partition because the batch is tiny. Broadcast was chosen over key salting because the dimension is tiny (salting would add a replicate-and-explode step for no gain) and over AQE skew join alone because AQE still shuffles the big side first.
3. **Before vs. after:** see the table. The plans confirm the change: baseline SQL plan contains `SortMergeJoin`, optimized contains `BroadcastExchange` + `BroadcastHashJoin` under `AdaptiveSparkPlan`.
4. **Caveat:** one daily batch is only ~3k rows, so wall-clock differences are small and partly JVM warm-up (in the baseline the two slowest tasks, 0.9 s, are the first ones launched, not the VIP task). The skew evidence is the **row/byte distribution per task**, which grows linearly with data volume.

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Your Strategy) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (default) — broadcast off (`autoBroadcastJoinThreshold=-1`), AQE off | Broadcast Hash Join (`F.broadcast(silver_clients)`), AQE + `skewJoin.enabled` on |
| **Stage Duration** | Join stage 18: 2.9 s (8 tasks) + dedup stage 16: 0.7 s; whole Silver write query: 3.5 s | Dedup + join stage 27: 1.4 s (1 task); whole Silver write query: 2.9 s |
| **Max Task Duration vs. Median** | 0.9 s vs. 0.2 s (4.7×) | 1.4 s vs. 1.4 s (1 task after AQE coalescing, 1.0×) |
| **Max Shuffle Read Size per Task** | 164.8 KiB / 1,675 rows vs. median 27.2 KiB / 263 rows (VIP partition, 6.4× rows) | No `client_id` shuffle; only the `event_id` dedup shuffle: 327.5 KiB / 3,161 rows in 1 coalesced task |
| **Spill (Memory / Disk)** | 0 B / 0 B | 0 B / 0 B |

### Spark UI Screenshots

- **Baseline (Skewed):** [docs/images/skew_baseline_stage.png](images/skew_baseline_stage.png) — stage 18, task 4 reads 1,675 rows vs. median 263.
- **Optimized:** [docs/images/skew_broadcast_stage.png](images/skew_broadcast_stage.png) — stage 27, no `client_id` exchange; the broadcast join runs inside the stage.

Reproduce:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/transform_crm_events.py --batch-date 2026-01-14 --join-strategy shuffle
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/transform_crm_events.py --batch-date 2026-01-14
```

---

## 6. Data Quality & Quarantine Architecture

<!-- TODO: List all Hard (`severity = ERROR`) and Soft (`severity = WARN`) checks implemented across Bronze, Silver, and Gold, along with quarantine routing rules and threshold justifications. -->

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Silver | `silver_timesheets` | `duplicate_rate` | WARN | Extra rows per non-null `ts_id` divided by all raw rows in the batch. The audit stores these as `failed_count` and `total_count`. | Warn when any duplicates occur and continue processing. |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
