# Run these targets from this example's directory.
.PHONY: help up status down clean logs generate-data validate simulate

UV ?= uv
PYTHON = $(UV) run --project ../.. --no-dev --extra otel --with pandas --with sqlalchemy --with psycopg2-binary python
COMPOSE = docker compose
CONTRACT ?= hdb_resale_data_contract.yaml
CSV ?= data/5k_65.csv
SIM_CSVS := data/5k_65.csv data/10k_75.csv data/50k_85.csv data/200k_95.csv
ARGS ?=

help:
	@echo "make up             Start the Docker stack"
	@echo "make generate-data  Generate the four synthetic CSVs"
	@echo "make validate       Validate one CSV (override with CSV=path)"
	@echo "make simulate       Generate any missing CSVs and validate all four"
	@echo "make status         Show service status"
	@echo "make logs           Follow Collector logs"
	@echo "make down           Stop the stack and retain data"
	@echo "make clean          Stop the stack and delete its Docker volumes"

up:
	$(COMPOSE) up -d --wait
	@echo "Overview: http://localhost:3000/d/hdb-dq"
	@echo "Trends:   http://localhost:3000/d/hdb-dq-trends"

status:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f collector

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v

generate-data:
	$(UV) run --no-project python generate_datasets.py --out-dir data

validate:
	$(PYTHON) validate_and_export.py --contract "$(CONTRACT)" --csv "$(CSV)" $(ARGS)

simulate:
	@for csv in $(SIM_CSVS); do \
		if [ ! -f "$$csv" ]; then $(MAKE) generate-data || exit 1; break; fi; \
	done
	$(PYTHON) validate_and_export.py --contract "$(CONTRACT)" --csv $(SIM_CSVS) $(ARGS)
