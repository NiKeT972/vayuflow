# Thin wrapper over the `vayuflow` CLI. On Windows without make, run the CLI lines directly.
PY ?= .venv/bin/python
ifeq ($(OS),Windows_NT)
PY := .venv/Scripts/python
endif
VF := $(PY) -m vayuflow.cli

.PHONY: install up down migrate ingest silver dbt dbt-docs probe lint fmt test test-unit

install:
	$(PY) -m pip install -e ".[dev]"
	$(PY) -m pre_commit install

up:
	docker compose up -d --wait
	$(VF) db migrate

down:
	docker compose down

migrate:
	$(VF) db migrate

ingest:
	$(VF) ingest $(if $(HOUR),--hour $(HOUR)) $(if $(SOURCES),--sources $(SOURCES))

# START/END are target hours (UTC, inclusive); ENGINE=spark to use PySpark
silver:
	$(VF) silver $(if $(START),--start $(START)) $(if $(END),--end $(END)) $(if $(ENGINE),--engine $(ENGINE))

# ARGS="build --select marts" to pass anything through to dbt
dbt:
	$(VF) dbt $(if $(ARGS),$(ARGS),build)

dbt-docs:
	$(VF) dbt docs generate

probe:
	$(PY) scripts/probe_sources.py

lint:
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

fmt:
	$(PY) -m ruff check --fix .
	$(PY) -m ruff format .

test:
	$(PY) -m pytest

test-unit:
	$(PY) -m pytest tests/unit
