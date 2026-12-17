# Operations Runbook

> **Instructions:** Keep this runbook up to date with your verified commands, backfill procedures, and troubleshooting notes.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2)
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   *(On Linux/macOS, update `AIRFLOW_UID` in `.env` with `id -u` so container logs/outputs match your host user.)*

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### Running Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open the Airflow UI at `http://localhost:8080` (default credentials: `admin` / `admin`).
2. Unpause the `medallion_daily_pipeline` DAG.
3. Trigger a single logical date or run a backfill via CLI:

```bash
# Trigger a single batch date
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --logical-date 2026-01-01

# TODO: Airflow backfill command, once all DAG tasks are wired:
# docker compose exec airflow-scheduler airflow dags backfill ...
```

### Verified Airflow run (2026-07-19)

The whole DAG was run for one day on 2026-12-17, on top of the 200-day `make` backfill:

```bash
docker compose exec airflow-scheduler airflow dags test medallion_daily_pipeline 2026-07-19
```

- First run (gates still placeholders): all 22 tasks succeeded on the first try in 368 s; the run is saved as `manual__2026-07-19T00:00:00+00:00` (state `success`) and shows in the Airflow Grid view.
- Fully wired DAG (landing sensor, real Bronze/Silver/Gold gates, reporting check, 1 core / 512 MB per Spark job): all 22 tasks green in 580 s. The gates ran 29 Bronze, 25 Silver and 33 Gold checks with no failure; the only WARN is the expected timesheet quarantine ratio.
- `airflow dags test` runs the tasks one after another without the scheduler, so the DAG can stay paused. Unpausing it instead lets the `@daily` schedule create a run for the latest interval, which has no landing data and fails.
- Pick the **last loaded day** for a one-off run. `clients`, `projects`, `fx_rates` and `employees_scd2` are rebuilt in full up to `{{ ds }}`, and Gold is rebuilt from them, so running an earlier day (e.g. `2026-01-05`) on a 200-day lakehouse shrinks those tables to that day's history.

On Windows, use the [PowerShell commands](../README.md#running-the-pipeline-on-windows) or replace `make` with `make -f MakefileW` in the examples below.

Until the DAG is fully wired, backfills run directly with Spark through the Makefile. `make ingest` and `make transform` start one Spark session and loop over the date range inside it, which is much faster than one `spark-submit` per job and day. `make gold` runs once at the end: every Gold mart is rebuilt in full from Silver, and `TO` / `DATE` only labels its DQ audit rows:

```bash
# Verified 14-day slice (2026-01-01 .. 2026-01-14)
make ingest FROM=2026-01-01 TO=2026-01-14
make transform FROM=2026-01-01 TO=2026-01-14
make gold TO=2026-01-14

# Full 200-day development backfill (2026-01-01 .. 2026-07-19)
make ingest FROM=2026-01-01 TO=2026-07-19
make transform FROM=2026-01-01 TO=2026-07-19
make gold TO=2026-07-19

# A single day (e.g. a re-run or the next holdout day 2026-07-20)
make ingest DATE=2026-07-20
make transform DATE=2026-07-20
make gold DATE=2026-07-20
```

Every job writes idempotently per `_batch_date`, so any range can be re-run and new holdout days (`2026-07-20` .. `2026-09-27`) can be processed incrementally with the same commands.

### Measured backfill timings

Full 200-day development backfill (`2026-01-01` .. `2026-07-19`) through the Makefile on a local Docker stack (1 Spark worker, 2 cores), measured on 2026-12-17. No concurrency or pool settings were tuned for the Makefile runs; each step is one Spark session. In Airflow, every task submits with `--conf spark.cores.max=1 --conf spark.executor.memory=512m` (the `SPARK_SUBMIT` prefix in the DAG), so two jobs fit on the 2-core / 2 GB worker at once instead of one job taking all cores.

| Step | Command | Duration |
| :--- | :--- | ---: |
| Bronze | `make ingest FROM=2026-01-01 TO=2026-07-19` | 408 s (~7 min) |
| Silver | `make transform FROM=2026-01-01 TO=2026-07-19` | 2,884 s (~48 min) |
| Gold | `make gold TO=2026-07-19` | 53 s |
| **Total** | | **~56 min** |

Silver dominates: it runs day by day, about 10 s per day early on and 13–16 s per day by July, because the SCD2 rebuild and the timesheet checks read a growing history. Gold rebuilds all 5 marts in under a minute.

<!-- TODO: 14-day slice timing (not measured separately) and Airflow backfill timing once the DAG is fully wired. -->

### 200-day results vs. the teacher's guide

All targets match exactly:

| Check | Result |
| :--- | :--- |
| Bronze row counts | employees 240,000 · timesheets 507,382 · fx_rates 852 · invoices 62,480 · expenses 101,491 · crm_events 601,497 · employee_surveys 2,059 |
| `silver_employees_scd2` | 1,399 versions, 1,200 employees, 113 exits (100 voluntary, 13 involuntary) from 2026-02-24, 0 overlapping versions |
| `silver_quarantine/timesheets` | 4,035 `post_termination` rows (plus 45,509 `invalid_hours`, 45,782 `missing_project_id`) |
| `silver_fx_rates_daily` | 1,200 rows, 0 NULL `rate` (ERROR check passed) |
| `silver_crm_events` | 601,497 rows, VIP_CORP_001 = 270,855 (45.0 %) |
| Gold EUR reconciliation | Σ Gold net revenue = Σ `silver_invoices.amount_eur` = 354,424,354.96 EUR |
| `dq_audit_results` | 0 FAIL. Every ERROR check passed (Silver and Gold); 793 expected WARNs (VIP skew share, timesheet duplicate and quarantine ratios, zombie timesheets, expense duplicates, blank survey comments) |

---

## 5. Idempotency Verification Procedure

Start the Docker stack and verify the landing dataset first. From the repository root, run the weekday and Saturday checks in PowerShell or Bash.

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/verify_idempotency.py --seed-through 2026-01-09 --batch-date 2026-01-05 2026-01-03
```

The script uses the same all-job Spark runners as the Makefile. It writes to `lakehouse/_replay/` on the shared Docker volume, leaving the normal pipeline tables alone. Run one verifier at a time. The initial Bronze and Silver backfill starts on January 1 and includes January 9, the first survey delivery needed by HR Gold. It also supplies weekday FX rates for Saturday. Omit `--seed-through` on subsequent runs to reuse that history.

For each date the verifier runs Bronze, Silver and Gold, records all active Delta table counts, then repeats the same date and prints both counts and the signed change. It checks whole tables, including historical partitions, all five Gold marts, Silver quarantine and `dq/dq_audit_results`. An empty table counts as zero. A missing required table, a new or removed table, or any count difference fails the check.

Each run replaces the report for that date. Keep a copy of the JSON files with the commit ID before repeating the test.

| Batch | Report on the host |
| --- | --- |
| Monday, January 5 | `lakehouse/_replay/replay-2026-01-05.json` |
| Saturday, January 3 | `lakehouse/_replay/replay-2026-01-03.json` |

Exit code 0 means every requested date passed. A comparison failure returns 1. A pipeline error stops execution and leaves the current report marked `incomplete` with any completed first snapshot. Check the Spark logs before retrying.

Equal counts establish row-count stability only. They cannot detect a duplicate that replaces a different row.

**Airflow replay of 2026-07-19.** The Airflow run in §4 processed `2026-07-19` a second time (the first time was `make ingest/transform/gold`). Every count was identical before and after, so the re-run duplicated nothing:

| Table | Rows (before = after) |
| --- | ---: |
| `bronze/timesheets` · `bronze/crm_events` | 507,382 · 601,497 |
| `silver_employees_scd2` · `silver_fx_rates_daily` | 1,399 · 1,200 |
| `silver_timesheets` · `silver_invoices` · `silver_crm_events` | 370,596 · 61,832 · 601,497 |
| `silver_quarantine/timesheets` | 90,710 |
| Gold: project_profitability · department_finance · client_engagement · hr_enps_analytics · churn_features | 5,600 · 294 · 188,326 · 173 · 1,200 |
| Gold net revenue (EUR) | 354,424,354.96 |
| `dq_audit_results` FAIL rows | 0 |

This covers one weekday run through Airflow; the weekday + Saturday replay with `verify_idempotency.py` above is still pending.

**Verification status.** Actual Spark counts for both dates are pending. The automated tests exercise the verifier with simulated pipeline outputs.

```bash
python -m pytest -q tests/test_verify_idempotency.py
```

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **Row counts differ from `SANITY_CHECKS.md` (expected, not a bug).**
  The delivered landing data contains roughly twice as many duplicates and anomalies
  as `SANITY_CHECKS.md` states, so several raw and Silver totals are higher or lower
  than the documented ones. The counts of distinct business keys match the
  documentation exactly, which shows that ingestion is complete and lossless; only
  the anomaly counts in the documentation are outdated. All values below were
  counted directly from `data/landing` for the 14-day slice (`2026-01-01`–`2026-01-14`):

  | Dataset / metric | `SANITY_CHECKS.md` | Actual landing data |
  | :--- | ---: | ---: |
  | `timesheets` raw rows | 34,675 | 36,368 |
  | `timesheets` distinct `ts_id` | 33,051 | 33,051 ✅ |
  | `timesheets` `project_id IS NULL` | 1,742 | 3,674 |
  | `timesheets` `hours <= 0` / `hours > 24` | 876 / 908 | 1,770 / 1,906 |
  | `expenses` raw rows | 6,894 | 7,191 |
  | `expenses` distinct `exp_id` | 6,552 | 6,552 ✅ |
  | `invoices` raw rows / orphans / unpaid | 4,445 / 43 / 1,352 | 4,445 / 43 / 1,352 ✅ |
  | `invoices` credit notes (`amount < 0`) | 232 | 455 |
  | `invoices` European dates (`DD.MM.YYYY`) | 211 | 441 |
  | `employee_surveys` raw rows | 760 | 787 |
  | `employee_surveys` distinct `survey_id` | 746 | 746 ✅ |
  | survey answers out of range / blank `written_answer` | 18 / 40 | 38 / 62 |

  Consequences in Silver:
  - `silver_timesheets` has **26,711** valid rows instead of the documented ~29,771:
    33,051 distinct `ts_id` minus rows with `NULL project_id` and/or invalid hours.
    A naive `dropDuplicates(["ts_id"])` applied directly to landing gives 26,709;
    the difference of 2 comes from our deterministic near-duplicate tie-breaker.
    Because of the higher anomaly rate, the `quarantine_ratio` check (WARN,
    threshold 8 %) reports about 19 % on every day.
  - `silver_invoices` contains 450 credit notes: the 455 negative amounts in landing
    minus 5 that are also orphan invoices and therefore quarantined.
  - `silver_survey_responses` has 742 rows: 787 raw − 41 duplicate submissions − 4
    with `enps_score` out of range.

  The quickest way to verify the raw figures is to read the 14 landing partitions
  in a `pyspark` shell and compare `count()` with
  `select("<key>").distinct().count()`.
