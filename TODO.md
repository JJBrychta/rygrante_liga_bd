# TODO

Everything that still needs work, with the file it lives in. Tick a box (`[x]`) when it's
done and put your name next to what you're working on so two people don't build the same thing.

Find leftover template markers any time with:
`grep -rn --exclude-dir=.venv --exclude-dir=data --exclude-dir=lakehouse -E "TODO|NotImplementedError" .`

## Today's order (last day)

Points from `evaluation_presentation_guide_v2.md`: Semester project 50, Day 3 lab 30,
handover deck 15, class activity / extra work 15 (+10 extra credit).

1. ~~**Gold** (step 2)~~ ✅ done: unblocks the dashboard, Gold gate, Slide 7 and the Finance/HR/CRM views
2. ~~**DAG wiring + gate scripts** (step 4)~~ ✅ done: DAG fully wired (sensor, 3 gates,
   reporting check) with a green run `manual__2026-07-19`; screenshot it for Slide 8
3. **Dashboard: DQ tab first** (step 6): needs only `dq_audit_results`, so it can start now
4. ~~**200-day run + numbers** (step 7)~~ ✅ done: real counts for Slides 2–8 are in `docs/runbook.md` §4
5. **Handover deck** (step 11): 15 slides, start the parts that don't need Gold now
   (Slides 1, 3–6, 10–15)
6. Docs and cleanup (steps 8–9), as time allows

## Done

- [x] Bronze: all 10 datasets (`spark_jobs/bronze/`)
- [x] Silver: clients, projects, FX, invoices, expenses, employees SCD2, timesheets, surveys, crm_events
- [x] DQ checks: `check_unique_key`, `check_non_empty_partition`, `check_scd2_no_overlaps`,
      `check_zero_null_eur`, `check_quarantine_ratio`, `check_duplicate_rate` (+ `tests/test_dq_checks.py`)
- [x] Local runners: `make ingest` / `make transform` (one Spark session for a date range)
- [x] Skew analysis + Spark UI screenshots for crm_events (`docs/images/`)
- [x] Gold: all 5 marts with DQ gates (`spark_jobs/gold/`, `tests/test_gold.py`), `check_in_range`
      + `check_reconciliation` in `dq/checks.py`, runner `make gold` (`gold_all.py`)
- [x] Docs: architecture §2 storage (Bronze/Silver/Gold), §4 tie-breakers, §6 Gold DQ checks,
      survey quarantine routing (incl. Gold driver join); runbook backfill via `make`,
      row-count differences vs SANITY_CHECKS; README layout

## Cross-check against the teacher's Bronze & Silver guides (2026-12-17)

Compared logically with `BRONZE_IMPLEMENTATION_GUIDE.md` and `SILVER_IMPLEMENTATION_GUIDE.md`
(their code was not run). Counts are from our lakehouse, days 1–14. The guides' numbers match
the current dataset, unlike `docs/SANITY_CHECKS.md`.

| Table | Ours | Guide | Verdict |
|---|---:|---:|---|
| All 10 Bronze tables | identical | e.g. timesheets 36,368, expenses 7,191 | ✅ match |
| `silver_clients` / `silver_projects` | 300 / 800 | 300 / 800 | ✅ |
| `silver_fx_rates_daily` | 84, 0 NULL | 84, 0 NULL | ✅ |
| `silver_invoices` (+ quarantine) | 4,402 (43 orphans), 450 credit notes, 1,335 unpaid, 0 NULL EUR | same | ✅ |
| `silver_expenses` | 6,552 | 6,552 | ✅ |
| `silver_survey_answers` (+ quarantine) | 7,422 (38), 61 blank comments | 7,422 (38), 61 | ✅ |
| `silver_timesheets` (+ quarantine) | 26,711 (6,340) | 26,709–26,711 (6,342) | ✅ guide accepts both; our tie-breaker prefers the valid copy |
| `silver_survey_responses` | 742 (+4 quarantined `enps_score_out_of_range`) | 746 (out-of-range kept, `enps_category = NULL`) | ⚠️ policy choice: the guide allows "validate consistently". Document it on Slide 4 |
| `silver_employees_scd2` | 1,204 versions | 1,200 ("0 changes in 14 days") | ⚠️ the data really has 4 changes in days 1–14 (EMP_0496 rate, EMP_0837/0856/1199 department). Ours is correct: the 200-day run hits the guide's **1,399 versions / 113 exits** exactly |
| `silver_crm_events` | 42,507, VIP_CORP_001 = 19,151 (45.05 %) | 42,507, VIP_CORP_001 = 19,151 (45.05 %) | ✅ |

Logic differences found (no wrong results, but gaps):
- [x] **No gate scripts yet**: done. `dq_bronze_gate.py`, `dq_silver_gate.py` and
      `dq_gold_gate.py` run as Airflow tasks after each layer (step 4).
- [ ] **Bronze missing file** is skipped silently for *every* dataset. The guide fails when a
      mandatory file is missing (sensor + gate) and deletes the stale partition when a file is
      re-run but gone (`handle_missing_daily_partition`). The sensor + `dq_bronze_gate` now
      cover the first part (a missing daily file fails the run); the stale-partition case is
      still open, a rare edge.
- [x] **`bronze/employee_surveys` doesn't exist before the first wave day** (01-09). The guide
      creates an empty table on day 1 so readers never hit "path does not exist". Our Silver
      survey job copes, and `dq_bronze_gate` skips the table until it exists.
- [ ] **`ingest_crm_surveys.py`**: the survey file check uses `os.path.exists`, so on `s3a://`
      paths a missing survey file would crash. Use the Spark file-system check from
      `ingest_finance.py` (only matters for MinIO).
- Different but fine: our Bronze keeps every column as text (the guide types some), FX flag is
  `is_filled` (guide: `is_forward_filled`), SCD2 rebuilds the full history each run.

## To do

### 2. Gold jobs (`spark_jobs/gold/`) ✅
All 5 implemented with tests in `tests/test_gold.py`.
- [x] `build_project_profitability.py` → `gold_project_profitability`
      (invoices + timesheets + employees SCD2 point-in-time rate + projects budget)
- [x] `build_department_finance.py` → `gold_department_finance` (expenses + headcount/utilization)
- [x] `build_client_engagement.py` → `gold_client_engagement` (crm_events + clients)
- [x] `build_hr_enps_analytics.py` → `gold_hr_enps_analytics` (surveys + employees SCD2)
- [x] `build_employee_churn_features.py` → `gold_employee_churn_features`
      (point-in-time ML features, cut at day 17 / wave 1)
- [x] Gold DQ checks: keys, no NULLs, sensible KPI ranges (in `dq/checks.py`)
- [x] EUR reconciliation check: Σ `silver_invoices.amount_eur` = Σ Gold net revenue
      (`net_revenue_reconciles_silver`); the real number for Slide 7 still has to be read off
      `dq_audit_results` after a run

### 3. Local Gold runner ✅
- [x] `spark_jobs/gold/gold_all.py` + `make gold` in `Makefile` and `MakefileL`
      (like `ingest_all` / `transform_all`)

### 4. Airflow DAG (`dags/medallion_daily_dag.py`)
- [x] `sense_landing_files`: the 3 full-load files + 5 mandatory daily files; `fx_rates` only on
      weekdays (Airflow `macros.ds_format(ds, ..., '%u')`); never require `employee_surveys`.
      Tested: Friday passes, Sunday passes without FX, 2026-07-20 fails listing 6 files
- [x] Bronze: replace the 4 `EmptyOperator` placeholders with real `spark-submit` tasks
      (green in the Airflow run for 2026-07-19, see runbook §4)
- [x] `spark_jobs/bronze/dq_bronze_gate.py`: `check_non_empty_partition` on the 5 mandatory
      daily tables + `fx_rates` (`allow_weekends_empty=True`) + not-null metadata; skip surveys
      if the table doesn't exist yet; write audit + `enforce_dq_gate` (also: full loads not empty)
- [x] Silver: replace placeholders with real tasks, in dependency order
      (Wave A: clients, projects, employees SCD2, fx → Wave B: timesheets, invoices_expenses,
      crm_events, surveys). Edges: SCD2 → timesheets, projects + fx → invoices_expenses,
      clients → crm_events; surveys reads only Bronze, so it starts right after the Bronze gate.
      Green in the Airflow run for 2026-07-19
- [x] `spark_jobs/silver/dq_silver_gate.py`: SCD2 no-overlap, zero NULL EUR, unique keys,
      quarantine ratio across all Silver tables (also: FX rate for the day, non-empty facts)
- [x] Gold: parallel tasks for the 5 marts (each runs its own DQ checks before writing;
      green in the Airflow run for 2026-07-19)
- [x] `dq_gold_gate` (`spark_jobs/gold/dq_gold_gate.py`): Gold schemas, primary keys, KPI
      sanity bounds, non-empty marts
- [x] `refresh_reporting_layer`: check the Gold tables exist (Streamlit reads Gold live via
      DuckDB, so there is no cache to refresh)
- [x] Each `spark-submit` with `--conf spark.cores.max=1 --conf spark.executor.memory=512m`
      so parallel tasks don't wait for the 2-core worker (shared `SPARK_SUBMIT` prefix in the DAG)
- [x] `end_date=datetime(2026, 9, 27)` so the DAG can't schedule dates without data
      (Airflow now shows `next_dagrun = None`)
- [x] Retries, execution timeouts, failure callback (already in `default_args`)
- [x] Update the module docstring (now describes the fully wired DAG)
- [x] First full DAG run: `airflow dags test medallion_daily_pipeline 2026-07-19`, all 22 tasks
      green in 368 s (gates still placeholders, sensor only checks `clients.csv`)

### 5. Idempotency & backfill test (in Airflow)
- [ ] Run the same `batch_date` twice (a weekday `2026-01-05` and a Saturday `2026-01-03`)
      → identical row counts in bronze, silver, silver_quarantine, gold and `dq_audit_results`
      (partly done: 2026-07-19 ran via `make` and again via Airflow with identical counts,
      runbook §5; the 01-05 / 01-03 replay with `verify_idempotency.py` is still pending)
- [ ] Backfill the 14-day slice, then all 200 days
- [ ] **70-day holdout** (`2026-07-20` to `2026-09-27`, 400 files): download it once the teacher
      releases it (only data up to 07-19 is local now) and replay it (Slide 8)
- [ ] Decide how to handle the holdout speed (Airflow vs `make` runners)

### 6. Reporting (`reporting/app.py`), fill in the 4 existing tabs
The file, tabs and DuckDB helpers (`reporting/db.py`) already exist; each tab still shows a
"TODO" message. Read only Gold and `dq_audit_results`.
- [ ] **Pipeline & DQ health** (can start now): rows ingested vs quarantined per day,
      failures by rule & table, PASS/WARN/FAIL history
- [ ] **Finance & project profitability**: net revenue vs credit notes, labor cost,
      top/bottom margin projects, budget burn, department expense breakdown
- [x] **HR, attrition & eNPS** (kubin48): company & department eNPS, Q02–Q10 drivers, attrition by
      department / work_mode / compa_ratio bucket, filterable written comments
- [x] **CRM client engagement** (kubin48): events by tier & event_type, VIP_CORP_001 share,
      API latency, critical ticket trends

### 7. Full run on all 200 days (`2026-01-01` to `2026-07-19`) and check against the guide ✅
Ran 2026-12-17 with `make ingest/transform/gold` in ~56 min; all targets match exactly.
Timings and full results are in `docs/runbook.md` §4.
- [x] Bronze: employees 240,000 · timesheets 507,382 · fx_rates 852 · invoices 62,480 ·
      expenses 101,491 · crm_events 601,497 · employee_surveys 2,059
- [x] `silver_employees_scd2`: 1,399 versions, 1,200 employees, 113 exits from 2026-02-24,
      0 overlaps (exact match; the 4 extra versions in days 1–14 are part of the 1,399)
- [x] `silver_quarantine/timesheets`: 4,035 rows with `post_termination` (proves the rule fires)
- [x] `silver_fx_rates_daily`: 1,200 rows, 0 NULL · `silver_crm_events`: 601,497 rows
- [x] Gold: all 5 marts built, every Gold DQ check PASS, EUR reconciliation
      354,424,354.96 EUR (Slide 7); 40 of 1,200 employees churned within the quarter

### 8. Documentation
- [ ] `docs/architecture.md`
  - [ ] §1 diagram: all 10 Bronze tables, Silver + quarantine, 5 Gold marts, DQ gates, Airflow, reporting
  - [x] §2 storage & partitioning table: Gold row
  - [x] §6 DQ & quarantine: table finished (Silver jobs, Bronze/Silver/Gold gates, Gold jobs)
  - [x] §7 orchestration & reporting design
- [ ] `docs/runbook.md`
  - [ ] §4 Airflow backfill command, 14-day and 200-day timings (200-day `make` timings done)
  - [ ] §5 idempotency proof (commands + row counts from step 5)
- [ ] `README.md`: describe the finished project + quickstart (the layout part is done)

### 9. Cleanup
- [x] Remove stale "TODO (Student Deliverable)" docstrings from implemented Bronze jobs:
      `ingest_hr.py`, `ingest_crm_surveys.py`, `ingest_reference.py`
- [x] Windows: add and document ingest/transform/gold targets in `MakefileW` and `make.ps1`
- [ ] `make ci` passes (lint, tests, gitleaks, semgrep, trivy); screenshot the green run for Slide 8

### 10. Bonus (+10)
- [ ] Churn model on `gold_employee_churn_features` (ROC-AUC + feature importances)
      **or** sentiment analysis on survey comments, shown in the HR dashboard (Slide 9)

### 11. Handover deck (15 pts, async: no live presentation)
Template: `student_handover_presentation_template.pptx`, 15 slides. Every slide must make sense
without anyone explaining it: real numbers, labelled screenshots, and the **slide notes** filled in.
Replace every `[INSERT …]` and `[X.XX]`. No secrets (`.env`, R2 keys) in any screenshot.

Part A: semester lakehouse
- [ ] Slide 1: team name, members + owned modules, repo URL **@ final commit SHA / tag**,
      Colab link, versions (Spark 3.5.5 / Delta 3.3.0 / Airflow 2.10.5; Colab Spark 4.3.0)
- [ ] Slide 2: summary KPI cards (data scope, 5 Gold / 4 views, VIP speed-up, Day 3 MAE/RMSE) + index
- [ ] Slide 3: architecture diagram (R2 manifest → Bronze → Silver → Gold, Airflow, quarantine
      side-path, holdout flow) + Bronze metadata columns + idempotent replay proof
- [ ] Slide 4: DQ table with **our** valid/quarantine counts per dataset (cross-check table above)
- [ ] Slide 5: SCD2 (versions, exits, no overlaps), FX spine (84 / 1,200 rows), tie-breaker rules
- [ ] Slide 6: VIP_CORP_001 skew: before/after Spark UI screenshots (`docs/images/`), speed-up ×
- [ ] Slide 7: Gold lineage/star diagram, row counts, EUR reconciliation, the 4 views
- [ ] Slide 8: green Airflow DAG screenshot (dev + holdout), green CI + pytest screenshot
- [ ] Slide 9: bonus work, or clearly "Not attempted"

Part B: Day 3 Demand Forecasting Lab (`Demand Forecasting Lab.ipynb`, Colab, 30 pts on its own)
- [ ] Notebook finished and executed: Milestones 1–3 + `predictions_val`
      (`Product_Code`, `Demand`, `Prediction`) with December 2016 MAE and RMSE
- [ ] Slide 10: business problem (1-month lead time) + Colab setup and schema
- [ ] Slide 11: at least 1 EDA chart + monthly target `(Product_Code, Year, Month) → sum(Demand)`
- [ ] Slide 12: ≥ 2 window/lag features + the no-leakage timeline (only months ≤ t−1)
- [ ] Slide 13: chronological train/test split diagram + `VectorAssembler` + `GBTRegressor`
      pipeline + baseline MAE/RMSE
- [ ] Slide 14: tuning table, feature-importance chart, December 2016 `predictions_val`
      MAE/RMSE + worst errors; state clearly that the test split ≠ the Dec 2016 holdout

Closing
- [ ] Slide 15: "who did what" table for every member, backed by `git shortlog -sn --all`,
      commit hashes / PR links, or a written reason why Git can't show it (e.g. Colab work)
- [ ] Export `.pptx` (+ optional PDF) and commit it to the repo / upload with the notebook

## Notes

- `docs/SANITY_CHECKS.md` row counts are from an older dataset. Use the teacher's Bronze/Silver
  guide numbers (table above) instead: they match our data.
- The job order lives in two places, the runners (`ingest_all`, `transform_all`, `gold_all`) and the
  Airflow DAG. When you add a job or dependency, update both. The DAG is the source of truth.
