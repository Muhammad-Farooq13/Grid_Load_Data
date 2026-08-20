.PHONY: help install download-data run-pipeline run-api test lint docker-build docker-up-duckdb docker-up-postgres clean

help:
	@echo "make install          - install Python dependencies"
	@echo "make download-data    - download the real PJM source CSVs into data/raw/"
	@echo "make run-pipeline     - run the full ingest->warehouse pipeline (DuckDB)"
	@echo "make run-api          - serve the warehouse marts over HTTP on :8000"
	@echo "make test             - run the pytest suite with coverage"
	@echo "make lint             - run ruff"
	@echo "make docker-build     - build the pipeline/API image"
	@echo "make docker-up-duckdb - run the DuckDB-backed stack in Docker"
	@echo "make docker-up-postgres - run the Postgres-backed stack in Docker"
	@echo "make clean            - remove generated bronze/silver/warehouse data"

install:
	pip install -r requirements.txt

download-data:
	bash scripts/download_data.sh

run-pipeline:
	python -m src.pipeline.orchestrator

run-api:
	uvicorn src.api.main:app --reload

test:
	pytest tests/ -v --cov=src --cov-report=term-missing

lint:
	ruff check src/ tests/

docker-build:
	docker build -t grid-load-pipeline .

docker-up-duckdb:
	docker compose --profile duckdb up --build

docker-up-postgres:
	docker compose --profile postgres up --build

clean:
	rm -rf data/bronze data/silver data/warehouse/*.duckdb*
