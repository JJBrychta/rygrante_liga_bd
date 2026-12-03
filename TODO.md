# TODO

Remaining work, in order. Tick a box (`[x]`) when it's done and put your name next to
what you're working on so two people don't build the same thing.

## Done

- [x] Bronze: all 10 datasets (`spark_jobs/bronze/`)
- [x] Silver: clients, projects, FX, invoices, expenses, employees SCD2, timesheets, surveys, crm_events
- [x] Local runners: `make ingest` / `make transform` (one Spark session for a date range)

## To do

1. **Remaining DQ checks** (`dq/checks.py`)
   - [ ] `check_non_empty_partition` (Bronze gate; empty weekend FX is allowed)
   - [ ] `check_scd2_no_overlaps` (Silver HR)

2. **Gold jobs** (`spark_jobs/gold/`), independent of each other, can be built in parallel
   - [ ] `gold_project_profitability`: invoices + timesheets + employees SCD2 + projects
   - [ ] `gold_department_finance`: expenses + employee headcount
   - [ ] `gold_client_engagement`: crm_events + clients
   - [ ] `gold_hr_enps_analytics`: surveys + employees SCD2
   - [ ] `gold_employee_churn_features`: point-in-time ML features (cut at day 17 / wave 1)
   - [ ] Gold DQ checks: keys, no NULLs, sensible KPI ranges

3. **Local Gold runner**
   - [ ] `gold_all.py` + `make gold` (like `ingest_all` / `transform_all`)

4. **Airflow DAG** (`dags/medallion_daily_dag.py`)
   - [ ] Replace `EmptyOperator` placeholders with real `spark-submit` tasks (Bronze → Silver → Gold)
   - [ ] Wire the 3 DQ gates: `dq_bronze_gate`, `dq_silver_gate`, `dq_gold_gate`
   - [ ] Retries, timeouts, failure callback
   - [ ] Landing file sensor (weekend-aware for FX)

5. **Idempotency & backfill test** in Airflow
   - [ ] Run the same `batch_date` twice → identical row counts in every layer
   - [ ] Backfill several days
   - [ ] Decide how to handle the 70-day holdout speed (Airflow vs `make` runners)

6. **Reporting**: 4 Streamlit views (`reporting/app.py`)
   - [ ] Pipeline & DQ health (reads `dq_audit_results`; can start now)
   - [ ] Finance & project profitability
   - [ ] HR, attrition & eNPS
   - [ ] CRM client engagement

7. **Full run on all 200 days** (`2026-01-01` to `2026-07-19`)
   - [ ] Check the numbers make sense (e.g. the timesheet termination rule fires at least sometimes)

8. **Documentation**
   - [ ] `docs/architecture.md`: diagram, partitioning & idempotency, SCD2 design, skew analysis
   - [ ] `docs/runbook.md`: commands, backfill, idempotency proof
   - [ ] `README.md`: quickstart

9. **Bonus (+10)**
   - [ ] Churn model on `gold_employee_churn_features` (ROC-AUC + feature importances)
     **or** sentiment analysis on survey comments

## Notes

- `docs/SANITY_CHECKS.md` row counts are from an older dataset: don't use them as expected values.
- The job order lives in two places, the runners (`ingest_all`, `transform_all`, `gold_all`) and the
  Airflow DAG. When you add a job or dependency, update both. The DAG is the source of truth.
