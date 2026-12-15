# Local OpenTelemetry stack for checking vowl's export_otel end to end.
# Run from this folder: `cd examples/6_dq_metrics/otel_stack && make otel-up`.
# Requires Docker. See README.md.

.PHONY: help otel-up otel-add-vowl-runs otel-logs otel-down otel-clean otel-clean-all otel-query-archive hdb-generate-data hdb-validate hdb-simulate

UV ?= uv
COMPOSE := docker compose -f docker-compose.yml
ARGS ?= --runs 5
PYTHON = $(UV) run --no-dev --extra otel --with sqlalchemy --with psycopg2-binary python
HDB_DIR := ../hdb_resale
CSV ?= $(HDB_DIR)/data/5k_65.csv
HDB_CSVS := $(addprefix $(HDB_DIR)/data/,5k_65.csv 10k_75.csv 50k_85.csv 200k_95.csv)
HDB_ARGS ?=

help:
	@echo "Available targets:"
	@echo "  otel-up             Start the stack (collector, Prometheus, Tempo, Loki, S3 archive, PostgreSQL, Grafana)"
	@echo "  otel-add-vowl-runs  Send sample validation runs to the stack (ARGS=\"--runs 10\")"
	@echo "  hdb-generate-data   Regenerate the four synthetic HDB resale flat prices CSVs"
	@echo "  hdb-validate        Validate one HDB resale flat prices CSV (override with CSV=path)"
	@echo "  hdb-simulate        Generate missing HDB resale flat prices CSVs and validate all four"
	@echo "  otel-logs           Follow what the collector receives"
	@echo "  otel-down           Stop the stack, keeping its data"
	@echo "  otel-clean          Stop the stack and delete Prometheus, Tempo, Loki and Grafana data (keeps PostgreSQL and S3)"
	@echo "  otel-clean-all      Stop the stack and delete all data, including the S3 archive"
	@echo "  otel-query-archive  Query the S3 archive with SQL (SQL=\"SELECT ...\")"

otel-up:
	$(COMPOSE) up -d --wait
	@echo "Grafana dashboard: http://localhost:3000/d/vowl-dq"
	@echo "Data Quality Metrics: http://localhost:3000/d/hdb-dq"
	@echo "Data Quality Trends & Run History: http://localhost:3000/d/hdb-dq-trends"
	@echo "OTLP endpoints:    grpc http://localhost:4317, http http://localhost:4318"

otel-add-vowl-runs:
	$(PYTHON) send_sample_runs.py --store-postgres $(ARGS)
	@echo "View the runs at http://localhost:3000/d/vowl-dq"

hdb-generate-data:
	$(UV) run --no-project python $(HDB_DIR)/generate_datasets.py --out-dir $(HDB_DIR)/data

hdb-validate:
	$(PYTHON) send_sample_runs.py --store-postgres --hdb-csv "$(CSV)" $(HDB_ARGS)

hdb-simulate:
	$(UV) run --no-project python $(HDB_DIR)/generate_datasets.py --out-dir $(HDB_DIR)/data --missing-only
	$(PYTHON) send_sample_runs.py --store-postgres --hdb-csv $(HDB_CSVS) $(HDB_ARGS)

otel-logs:
	$(COMPOSE) logs -f collector

otel-down:
	$(COMPOSE) down

otel-clean:
	$(COMPOSE) down
	docker volume rm -f vowl-otel_prometheus-data vowl-otel_tempo-data vowl-otel_loki-data vowl-otel_grafana-data

otel-clean-all:
	$(COMPOSE) down -v

otel-query-archive:
	$(UV) run python query_archive.py $(if $(SQL),--sql "$(SQL)")
