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

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | `mode("overwrite")` + `replaceWhere "_batch_date = '<date>'"`: only that day's partition is replaced, other days stay untouched |
| **Silver (Daily Facts)** | `lakehouse/silver/<table>` | `_batch_date` | `silver_timesheets`, `silver_invoices`, `silver_expenses`, `silver_crm_events`, `silver_survey_responses`, `silver_survey_answers`: `overwrite` + `replaceWhere` for the batch day |
| **Silver (Full Rebuild)** | `lakehouse/silver/<table>` | None | `silver_clients`, `silver_projects`, `silver_fx_rates_daily`, `silver_employees_scd2`: full `overwrite` on every run (dimensions, the forward-filled FX calendar and the SCD2 history are rebuilt from Bronze) |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Daily facts and `projects`: `overwrite` + `replaceWhere` for the batch day. `employees` and `fx_rates`: full `overwrite`, rebuilt together with their full-rebuild Silver table. `clients`: Delta `delete` of the `_batch_date` + `append` |
| **Gold** | `lakehouse/gold/<table>` | None | `gold_project_profitability`, `gold_department_finance`, `gold_client_engagement`, `gold_hr_enps_analytics`, `gold_employee_churn_features`: full `overwrite` (+ `overwriteSchema`) rebuilt from current Silver on every run, stamped with `_gold_updated_at`. The DQ gate runs first, so a failed hard check leaves the previous mart in place |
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

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | Within the daily batch, prefer hours in (0, 24], then sort ascending by hours, employee, project, work date, source file and ingestion time, with nulls last. | Timesheet IDs are date-specific. Business fields resolve near-duplicates before ingestion metadata. Validate the selected row against the employee version effective on its work date. |
| `expenses` | `exp_id` | Newest `_ingested_at`, then lowest `amount`, then `department` ascending, then `category` ascending. | In the course data every near-duplicate is an inflated copy (+0.2–9 %) of the original, so the lowest amount is the original. The fixed column order makes every re-run pick the same row. |
| `employee_surveys` | `survey_id` | Earliest `submitted_at` (nulls last), then earliest `_ingested_at`, then `answers_raw` ascending. A `survey_id` already accepted in an earlier batch is also a duplicate. | Keeps the first submission. The last key is the full raw payload, so the order is total and re-runs always pick the same row. Rejected copies go to quarantine with `duplicate_survey_id`. |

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
| Silver | `silver_survey_responses` | `not_null_survey_id` | `ERROR` | `survey_id IS NOT NULL` | Fail task |
| Silver | `silver_survey_responses` | `unique_survey_id` | `ERROR` | No duplicate `survey_id` after dedup | Fail task |
| Silver | `silver_survey_answers` | `quarantine_ratio_le_8pct` | WARN | Quarantined answers / all answers in the batch > 8 % | Warn and continue |
| Silver | `silver_survey_answers` | `missing_written_comment` | WARN | `written_answer` is NULL or blank (flagged as `has_written_comment = false`, not an error) | Warn and continue |
| Gold | `gold_project_profitability` | `unique_project_id_year_month` | `ERROR` | One row per `(project_id, year_month)` | Fail task, previous mart kept |
| Gold | `gold_project_profitability` | `not_null_hourly_rate_eur` | `ERROR` | Every timesheet hour is priced with the SCD2 rate valid on `work_date` | Fail task, previous mart kept |
| Gold | `gold_project_profitability` | `net_revenue_reconciles_silver` | `ERROR` | Gold net revenue (EUR) = Silver invoices total, tolerance 0.01 | Fail task, previous mart kept |
| Gold | `gold_department_finance` | `unique_department_category_year_month` | `ERROR` | One row per `(department, category, year_month)` | Fail task, previous mart kept |
| Gold | `gold_department_finance` | `in_range_total_expense_eur` | `ERROR` | `total_expense_eur >= 0` | Fail task, previous mart kept |
| Gold | `gold_client_engagement` | `unique_client_id_client_tier_event_type_event_date` | `ERROR` | One row per `(client_id, client_tier, event_type, event_date)` | Fail task, previous mart kept |
| Gold | `gold_client_engagement` | `not_null_client_tier` | `ERROR` | Every event matches a client tier | Fail task, previous mart kept |
| Gold | `gold_client_engagement` | `in_range_event_count`, `in_range_avg_api_latency_ms` | `ERROR` | `event_count >= 1`, `avg_api_latency_ms >= 0` | Fail task, previous mart kept |
| Gold | `gold_hr_enps_analytics` | `unique_department_seniority_level_work_mode_survey_wave` | `ERROR` | One row per `(department, seniority_level, work_mode, survey_wave)` | Fail task, previous mart kept |
| Gold | `gold_hr_enps_analytics` | `in_range_enps_score` | `ERROR` | `enps_score` within `[-100, 100]` | Fail task, previous mart kept |
| Gold | `gold_employee_churn_features` | `unique_emp_id` | `ERROR` | One row per `emp_id` | Fail task, previous mart kept |
| Gold | `gold_employee_churn_features` | `not_null_compa_ratio`, `in_range_compa_ratio` | `ERROR` | `compa_ratio` not NULL and within `[0.01, 100]` | Fail task, previous mart kept |
| <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

### Survey quarantine routing

Surveys are validated on two levels. A response (`silver_survey_responses`) is quarantined to `silver_quarantine/survey_responses` when it is a duplicate `survey_id` (also across earlier batches), has a missing key or timestamp, or has an `enps_score` that is missing or outside `0–10`. After `explode()` and the join with `survey_questions`, each answer is checked against its own `[scale_min, scale_max]`; only the invalid answer goes to `silver_quarantine/survey_answers`, so one bad answer does not reject the other nine. A response rejected *only* for its eNPS still contributes its valid `Q02`–`Q10` answers, so `silver_survey_answers` can hold answers whose `survey_id` is not in `silver_survey_responses` (4 surveys in the 14-day slice: 742 valid responses vs. 746 surveys with valid answers).

In Gold, `gold_hr_enps_analytics` takes eNPS metrics (`respondent_count`, `enps_score`) from `silver_survey_responses`, enriched with the respondent's SCD2 attributes valid on the submission date. Driver averages (`Q02`–`Q10`) come from `silver_survey_answers` inner-joined to those responses on `survey_id`, so each group and wave averages only answers from valid responses. The driver answers of eNPS-rejected surveys (about 40 of 7,422 answer rows in the 14-day slice) are left out on purpose: drivers and eNPS then describe the same respondents. `gold_employee_churn_features` uses the same join for its wave-1 driver features.

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
