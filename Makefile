# Thin wrapper over the `vayuflow` CLI. On Windows without make, run the CLI lines directly.
PY ?= .venv/bin/python
ifeq ($(OS),Windows_NT)
PY := .venv/Scripts/python
endif
VF := $(PY) -m vayuflow.cli

.PHONY: install up down migrate ingest silver dbt dbt-docs run-hourly run-daily backfill serve bench bench-compare status status-deploy status-preview backup-now probe lint fmt test test-unit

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

run-hourly:
	$(VF) run hourly $(if $(HOUR),--hour $(HOUR))

run-daily:
	$(VF) run daily

# make backfill START=2026-11-01 END=2026-11-30   (END inclusive; resumable)
backfill:
	$(VF) backfill --start $(START) --end $(END) $(if $(CHUNK),--chunk-hours $(CHUNK))

serve:
	$(VF) serve

status:  ## export status-page/public/status.json from the warehouse
	$(VF) status-export

status-deploy:  ## export, then deploy status-page/ to Vercel (needs VERCEL_TOKEN in .env)
	$(VF) status-export --deploy

status-preview:  ## serve the status page on http://127.0.0.1:8765
	python -m http.server 8765 --bind 127.0.0.1 --directory status-page/public

backup-now:  ## take a warehouse dump now (the pg-backup service also does this nightly)
	docker compose exec pg-backup sh -c 'f=/backups/vayuflow_$$(date -u +%Y%m%dT%H%MZ).dump; pg_dump -Fc -f "$$f" && ls -lh "$$f"'

bench:  ## make bench LABEL=baseline [DBT=1]
	$(VF) bench --label $(LABEL) $(if $(DBT),--dbt)

bench-compare:  ## make bench-compare A=baseline B=tuned
	$(VF) bench-compare $(A) $(B)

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
