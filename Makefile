SHELL := /bin/bash
PYTHON ?= python3.12
VENV := .venv
COMPOSE := docker compose

# Export .env so jobs run from the local venv see the same settings as the stack.
ifneq (,$(wildcard .env))
include .env
export
endif
export PYTHONPATH := src
export GX_ANALYTICS_ENABLED := false
# One run id shared by the steps of a local run.
RUN_ID ?= manual_$(shell date -u +%Y%m%dT%H%M%S)

.DEFAULT_GOAL := help
.PHONY: help profile bronze silver gold reports dashboards pipeline venv env images up down ps logs smoke smoke-local lint format test clean

help: ## List the available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

venv: ## Create .venv and install the pinned dependencies
	test -d $(VENV) || $(PYTHON) -m venv $(VENV)
	$(VENV)/bin/pip install -r requirements-dev.txt

env: ## Create .env from .env.example with generated secrets (never overwrites)
	$(PYTHON) scripts/make_env.py

images: env ## Build the Airflow/Spark and Superset images
	$(COMPOSE) build

up: env ## Start Postgres, Airflow and Superset
	@mkdir -p dq_reports && chmod a+rwx dq_reports
	$(COMPOSE) up -d --build --wait
	@echo "Airflow  http://localhost:$${AIRFLOW_HOST_PORT:-8080}   (user and password: AIRFLOW_ADMIN_* in .env)"
	@echo "Superset http://localhost:$${SUPERSET_HOST_PORT:-8088}   (user and password: SUPERSET_ADMIN_* in .env)"
	@echo "Postgres localhost:$${POSTGRES_HOST_PORT:-5433}, database $${WAREHOUSE_DB}"

down: ## Stop the stack (data volumes are kept)
	$(COMPOSE) down

ps: ## Show the state of the services
	$(COMPOSE) ps

logs: ## Follow the logs of all services
	$(COMPOSE) logs -f --tail=100

smoke: ## Run the Spark -> Postgres smoke test inside the Airflow container
	$(COMPOSE) exec -e PYTHONPATH=/opt/project/src airflow-scheduler \
		bash -c '$$BERKA_JOBS_PYTHON -m berka_mart.smoke'

smoke-local: ## Run the same smoke test from the local venv (stack must be up)
	$(VENV)/bin/python -m berka_mart.smoke

lint: ## Lint Python code
	$(VENV)/bin/ruff check .
	$(VENV)/bin/ruff format --check .

format: ## Format and auto-fix Python code
	$(VENV)/bin/ruff check --fix .
	$(VENV)/bin/ruff format .

test: ## Run the unit tests
	$(VENV)/bin/pytest

clean: ## Stop the stack and DELETE its volumes (warehouse and metadata)
	$(COMPOSE) down -v

profile: ## Profile the raw files and write profiling/profiling_report.md
	$(VENV)/bin/python profiling/profile_berka.py

bronze: ## Load the raw files into Bronze and run Gate 0, from the local venv
	$(VENV)/bin/python -m berka_mart.bronze.load --run-id $(RUN_ID)
	$(VENV)/bin/python -m berka_mart.quality.gate_0 --run-id $(RUN_ID)

# BATCH selects the Bronze batch to transform; empty means the latest one.
silver: ## Build Silver from a Bronze batch and run Gate 1, from the local venv
	$(VENV)/bin/python -m berka_mart.silver.build $(if $(BATCH),--run-id $(BATCH))
	$(VENV)/bin/python -m berka_mart.quality.gate_1 $(if $(BATCH),--run-id $(BATCH))

gold: ## Build Gold from Silver and run Gate 2, from the local venv
	$(VENV)/bin/python -m berka_mart.gold.build
	$(VENV)/bin/python -m berka_mart.quality.gate_2

reports: ## Create the report views read by the dashboards, from the local venv
	$(VENV)/bin/python -m berka_mart.marts.build

SUPERSET_EXEC := $(COMPOSE) exec \
	-e WAREHOUSE_URI=postgresql+psycopg2://$(WAREHOUSE_USER):$(WAREHOUSE_PASSWORD)@postgres:5432/$(WAREHOUSE_DB) \
	-e SUPERSET_ADMIN_USER=$(SUPERSET_ADMIN_USER) superset python /app/dashboards/build_dashboards.py

dashboards: ## Create or update the Superset dashboards (the report views must exist)
	@$(SUPERSET_EXEC) --check
	@$(SUPERSET_EXEC)

pipeline: ## Trigger the pipeline DAG in Airflow
	$(COMPOSE) exec airflow-scheduler airflow dags trigger berka_pipeline
