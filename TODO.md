# TODO

Everything that still needs work, in order, with the file it lives in. Tick a box (`[x]`)
when it's done and put your name next to what you're working on so two people don't build
the same thing.

Find leftover template markers any time with:
`grep -rn --exclude-dir=.venv --exclude-dir=data --exclude-dir=lakehouse -E "TODO|NotImplementedError" .`

## Done

- [x] Bronze: all 10 datasets (`spark_jobs/bronze/`)
- [x] Silver: clients, projects, FX, invoices, expenses, employees SCD2, timesheets, surveys, crm_events
- [x] DQ checks: `check_unique_key`, `check_zero_null_eur`, `check_quarantine_ratio`, `check_duplicate_rate`
- [x] Local runners: `make ingest` / `make transform` (one Spark session for a date range)
- [x] Skew analysis + Spark UI screenshots for crm_events (`docs/images/`)

## To do

### 1. Remaining DQ checks (`dq/checks.py`)
- [x] `check_non_empty_partition` (Bronze gate; empty weekend FX is allowed)
- [x] `check_scd2_no_overlaps` (Silver HR; now also used by `transform_employees_scd2.py`)
- [x] Remove the "TODO: Implement the full ... DQ rule suite" note at the top of the file
- [x] Tests: `tests/test_dq_checks.py`
- Calling them from the Airflow gates is part of step 4.

### 2. Gold jobs (`spark_jobs/gold/`), independent of each other, can be built in parallel
Each file currently raises `NotImplementedError`. Each one also needs a test in `tests/`.
- [ ] `build_project_profitability.py` → `gold_project_profitability`
      (invoices + timesheets + employees SCD2 point-in-time rate + projects budget)
- [ ] `build_department_finance.py` → `gold_department_finance` (expenses + headcount/utilization)
- [ ] `build_client_engagement.py` → `gold_client_engagement` (crm_events + clients)
- [ ] `build_hr_enps_analytics.py` → `gold_hr_enps_analytics` (surveys + employees SCD2)
- [ ] `build_employee_churn_features.py` → `gold_employee_churn_features`
      (point-in-time ML features, cut at day 17 / wave 1)
- [ ] Gold DQ checks: keys, no NULLs, sensible KPI ranges (in `dq/checks.py`)

### 3. Local Gold runner
- [ ] `spark_jobs/gold/gold_all.py` + `make gold` in `Makefile` and `MakefileL`
      (like `ingest_all` / `transform_all`)

### 4. Airflow DAG (`dags/medallion_daily_dag.py`)
- [ ] Landing file sensor: check each daily batch file exists (weekend-aware for FX, survey waves)
- [ ] Bronze: replace `EmptyOperator` placeholders with real `spark-submit` tasks
- [ ] `dq_bronze_gate`: mandatory daily partitions are non-empty
- [ ] Silver: replace placeholders with real tasks, in dependency order
      (clients → crm_events; projects + fx → invoices_expenses; employees → timesheets; surveys)
- [ ] `dq_silver_gate`: SCD2 no-overlap, zero NULL EUR amounts, quarantine ratio
- [ ] Gold: parallel tasks for the 5 marts
- [ ] `dq_gold_gate`: Gold schemas, primary keys, KPI sanity bounds
- [ ] `refresh_reporting_layer`: check the Gold tables exist (or refresh a cache)
- [ ] Retries, execution timeouts, failure callback logging
- [ ] Update the module docstring (it still says "TODO placeholders")

### 5. Idempotency & backfill test (in Airflow)
- [ ] Run the same `batch_date` twice (e.g. `2026-01-05`) → identical row counts in bronze,
      silver, silver_quarantine, gold and `dq_audit_results`
- [ ] Backfill the 14-day slice, then all 200 days
- [ ] Decide how to handle the 70-day holdout speed (Airflow vs `make` runners)

### 6. Reporting (`reporting/app.py`), fill in the 4 existing tabs
The file, tabs and DuckDB helpers (`reporting/db.py`) already exist; each tab still shows a
"TODO" message. Read only Gold and `dq_audit_results`.
- [ ] **Pipeline & DQ health** (can start now): rows ingested vs quarantined per day,
      failures by rule & table, PASS/WARN/FAIL history
- [ ] **Finance & project profitability**: net revenue vs credit notes, labor cost,
      top/bottom margin projects, budget burn, department expense breakdown
- [ ] **HR, attrition & eNPS**: company & department eNPS, Q02–Q10 drivers, attrition by
      department / work_mode / compa_ratio bucket, filterable written comments
- [ ] **CRM client engagement**: events by tier & event_type, VIP_CORP_001 share,
      API latency, critical ticket trends

### 7. Full run on all 200 days (`2026-01-01` to `2026-07-19`)
- [ ] Check the numbers make sense (e.g. the timesheet termination rule fires at least sometimes)

### 8. Documentation
- [ ] `docs/architecture.md`
  - [ ] §1 diagram: all 10 Bronze tables, Silver + quarantine, 5 Gold marts, DQ gates, Airflow, reporting
  - [ ] §2 storage & partitioning table (Silver and Gold rows still TODO)
  - [ ] §4 tie-breaker table: `expenses` and `employee_surveys` rows
  - [ ] §6 DQ & quarantine: list every hard/soft check
  - [ ] §7 orchestration & reporting design
- [ ] `docs/runbook.md`
  - [ ] §4 14-day and 200-day backfill commands, how long they took
  - [ ] §5 idempotency proof (commands + row counts from step 5)
  - [ ] §7 troubleshooting: issues we hit (weekend FX, Spark cores, Delta snapshot partitions…)
  - [ ] Add the `make ingest` / `make transform` / `make gold` commands
- [ ] `README.md`: replace the template's "TODO skeletons" / "Student Deliverables" text with
      what we actually built + a quickstart

### 9. Cleanup
- [ ] Remove stale "TODO (Student Deliverable)" docstrings from implemented Bronze jobs:
      `ingest_hr.py`, `ingest_crm_surveys.py`, `ingest_reference.py`
- [ ] Windows: `MakefileW` / `make.ps1` have no ingest/transform/gold targets (add or document)
- [ ] `make ci` passes (lint, tests, gitleaks, semgrep, trivy)

### 10. Bonus (+10)
- [ ] Churn model on `gold_employee_churn_features` (ROC-AUC + feature importances)
      **or** sentiment analysis on survey comments, shown in the HR dashboard

## Notes

- `docs/SANITY_CHECKS.md` row counts are from an older dataset: don't use them as expected values.
- The job order lives in two places, the runners (`ingest_all`, `transform_all`, `gold_all`) and the
  Airflow DAG. When you add a job or dependency, update both. The DAG is the source of truth.
