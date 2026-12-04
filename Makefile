# Shortcuts for the pipeline. Run inside the Docker image, where make, Java
# and the JDBC driver are installed:
#   docker compose run --rm pipeline make run-all
# Variables can be overridden on the command line: make generate DAYS=3

PY := uv run python -m
# Fixed default start: the seeded generator then always produces the same
# sample data, and the example queries in sql/analysis match it.
START_DATE ?= 2026-10-14
DAYS ?= 8
# Empty: the jobs default to yesterday (UTC).
DATE ?=
DATE_ARG := $(if $(DATE),--date $(DATE))

# Not files: always run these targets, even if a file has the same name.
.PHONY: help generate init run run-all check test lint clean

help:
	@echo "make generate [START_DATE=2026-10-14] [DAYS=8]  synthetic bronze batches"
	@echo "make run [DATE=YYYY-MM-DD]                      full pipeline for one batch"
	@echo "make run-all                                    every bronze batch, in order"
	@echo "make check [DATE=YYYY-MM-DD]                    quality checks only"
	@echo "make test | lint | clean"

generate:
	$(PY) generator.generate_events --start-date $(START_DATE) --days $(DAYS)

# Idempotent: every statement in sql/schema is IF NOT EXISTS.
init:
	$(PY) jobs.init_db

# Each step reads what the previous one wrote. make stops at the first
# step that fails, including a failed critical quality check.
run: init
	$(PY) jobs.bronze_to_silver $(DATE_ARG)
	$(PY) jobs.load_silver $(DATE_ARG)
	$(PY) jobs.silver_to_gold $(DATE_ARG)
	$(PY) quality.checks $(DATE_ARG)

# Batches in date order, as a daily scheduler would run them. The dates come
# from the bronze folder names: batch_date=YYYY-MM-DD.
run-all: init
	@for dir in $$(ls -d data/bronze/batch_date=* | sort); do \
		date=$${dir##*=}; \
		echo "=== batch $$date ==="; \
		$(MAKE) --no-print-directory run DATE=$$date || exit 1; \
	done

check:
	$(PY) quality.checks $(DATE_ARG)

test:
	uv run pytest

lint:
	uv run ruff check .
	uv run ruff format --check .

# Local files only: the warehouse is emptied with docker compose down -v.
clean:
	rm -rf data/silver data/quarantine
