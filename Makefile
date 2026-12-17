# ==============================================================================
# rygrante_liga_bd — developer shortcuts
#
# Run `make` (or `make help`) to list targets.
# The CI targets mirror .github/workflows/ci.yml so you can reproduce CI locally
# before pushing. Security scanners run in Docker, so nothing extra to install.
# Requires: uv, Docker, GNU make. Linux: use MakefileL. Windows: use MakefileW.
# ==============================================================================

.DEFAULT_GOAL := help
SHELL := /bin/bash

COMPOSE          ?= docker compose
GITLEAKS_VERSION ?= v8.30.1
SEMGREP_IMAGE    ?= semgrep/semgrep:latest
TRIVY_IMAGE      ?= aquasec/trivy:latest

# Local-only paths that CI never sees (secrets, data, build state) — keep them
# out of the Trivy scan so it doesn't flag your own .env credentials.
TRIVY_SKIP_DIRS  := data,lakehouse,logs,.venv,.idea,.ruff_cache,.pytest_cache
TRIVY_SKIP_FILES := .env

.PHONY: help ci ci-fast lint uv-check fix test test-host gitleaks semgrep trivy \
        up down restart ps logs build

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "; printf "\nUsage: make \033[36m<target>\033[0m\n"} \
		/^##@/ {printf "\n\033[1m%s\033[0m\n", substr($$0, 5)} \
		/^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

##@ CI (mirrors .github/workflows/ci.yml)

ci: lint test gitleaks semgrep trivy ## Run the full CI pipeline locally (all 5 jobs)
	@echo -e "\n\033[32m✔ All CI jobs passed\033[0m"

ci-fast: lint test ## Run only lint + tests (quick pre-push check)
	@echo -e "\n\033[32m✔ lint + tests passed\033[0m"

lint: uv-check ## Job lint-and-uv: uv lock, Ruff lint/format, script + Compose syntax
	uv run ruff check .
	uv run ruff format --check .
	bash -n scripts/download_data.sh
	$(COMPOSE) config --quiet
	@echo -e "\033[32m✔ lint-and-uv passed\033[0m"

uv-check:
	uv lock --check
	uv sync --frozen --dev --quiet

fix: ## Auto-fix Ruff lint issues and reformat code
	uv run ruff check --fix .
	uv run ruff format .

test: ## Ruff format check, then pytest inside the Spark container (no local Java needed)
	uv run ruff format --check .
	$(COMPOSE) run --rm spark-master pytest -v

test-host: ## Job unit-tests exactly like CI (needs Java 17 on your machine)
	uv run pytest -v

gitleaks: ## Job gitleaks: scan committed Git history for secrets
	docker run --rm -v "$(CURDIR):/repo" zricethezav/gitleaks:$(GITLEAKS_VERSION) \
		git --verbose --redact --config /repo/.gitleaks.toml /repo

semgrep: ## Job semgrep: static security analysis (Python, Docker, Compose, secrets)
	docker run --rm -v "$(CURDIR):/src" -w /src $(SEMGREP_IMAGE) \
		semgrep scan --config p/python --config p/dockerfile \
		--config p/docker-compose --config p/secrets --error --metrics=off

trivy: ## Job trivy: CRITICAL/HIGH vulnerability, secret and IaC scans
	docker run --rm -v "$(CURDIR):/src" -v trivy-cache:/root/.cache $(TRIVY_IMAGE) \
		fs --scanners vuln,secret --severity CRITICAL,HIGH --ignore-unfixed --exit-code 1 \
		--skip-dirs $(TRIVY_SKIP_DIRS) --skip-files $(TRIVY_SKIP_FILES) /src
	docker run --rm -v "$(CURDIR):/src" -v trivy-cache:/root/.cache $(TRIVY_IMAGE) \
		config --severity CRITICAL,HIGH --exit-code 1 --skip-dirs $(TRIVY_SKIP_DIRS) /src

##@ Docker stack

up: ## Start the stack (Spark, Airflow, Streamlit) in the background
	$(COMPOSE) up -d

build: ## Rebuild images and start the stack
	$(COMPOSE) up -d --build

down: ## Stop the stack (keeps data and volumes)
	$(COMPOSE) down

restart: down up ## Restart the stack

ps: ## Show container status
	$(COMPOSE) ps -a

logs: ## Follow logs (all services, or one: make logs s=airflow-webserver)
	$(COMPOSE) logs -f --tail 100 $(s)

##@ Bronze ingestion (stack must be up: make up)
# One day:   make ingest DATE=2026-01-05
# A range:   make ingest-finance FROM=2026-01-01 TO=2026-01-14
# No dates:  days 1-14. Full 200 days: FROM=2026-01-01 TO=2026-07-19
# Each target starts ONE Spark session and loops over the dates inside it (fast backfills).

DATE ?=
FROM ?= $(or $(DATE),2026-01-01)
TO   ?= $(or $(DATE),2026-01-14)
SUBMIT := $(COMPOSE) exec -T spark-master /opt/spark/bin/spark-submit \
	--master spark://spark-master:7077
INGEST := $(SUBMIT) /opt/workspace/spark_jobs/bronze/ingest_all.py --from $(FROM) --to $(TO)

.PHONY: ingest ingest-clients ingest-reference ingest-hr ingest-finance ingest-crm-surveys

ingest: ## Run ALL Bronze ingests in one Spark session (DATE= or FROM= TO=)
	$(INGEST) --jobs all

ingest-clients: ## Bronze clients (full load)
	$(INGEST) --jobs clients

ingest-reference: ## Bronze projects + survey_questions (full load)
	$(INGEST) --jobs reference

ingest-hr: ## Bronze employees + timesheets (daily)
	$(INGEST) --jobs hr

ingest-finance: ## Bronze fx_rates + invoices + expenses (daily)
	$(INGEST) --jobs finance

ingest-crm-surveys: ## Bronze crm_events + employee_surveys (daily)
	$(INGEST) --jobs crm-surveys

##@ Silver transformation (run the matching ingest first)
# Same DATE= / FROM= TO= as ingest. Full loads + FX run once (TO), daily jobs day by day.

TRANSFORM := $(SUBMIT) /opt/workspace/spark_jobs/silver/transform_all.py --from $(FROM) --to $(TO)

.PHONY: transform transform-clients transform-hr transform-surveys transform-crm transform-finance

transform: ## Run ALL Silver transforms in one Spark session (DATE= or FROM= TO=)
	$(TRANSFORM) --jobs all

transform-clients: ## Silver clients (full load)
	$(TRANSFORM) --jobs clients

transform-hr: ## Silver employees SCD2 + timesheets (daily)
	$(TRANSFORM) --jobs hr

transform-surveys: ## Silver survey responses + answers (daily)
	$(TRANSFORM) --jobs surveys

transform-crm: ## Silver clients (full) + crm_events (daily, broadcast join for skew)
	$(TRANSFORM) --jobs crm

transform-finance: ## Silver projects + FX (full) and invoices + expenses (daily)
	$(TRANSFORM) --jobs finance

##@ Gold marts (run the matching transform first)
# Each Gold job rebuilds its whole table from Silver, so there is no date range:
# it runs once, labelled with TO (the last processed day).

GOLD := $(SUBMIT) /opt/workspace/spark_jobs/gold/gold_all.py --batch-date $(TO)

.PHONY: gold gold-finance gold-hr gold-crm

gold: ## Build ALL 5 Gold marts in one Spark session (TO=last processed day)
	$(GOLD) --jobs all

gold-finance: ## Gold project profitability + department finance
	$(GOLD) --jobs finance

gold-hr: ## Gold HR eNPS analytics + churn ML features
	$(GOLD) --jobs hr

gold-crm: ## Gold client engagement
	$(GOLD) --jobs crm
