.PHONY: help ensure-dirs init build up-full up-stream up-orch up-analytics down logs clean \
        spark-init spark-batch verify-adls dbt-shell dbt-run dbt-test dbt-test-full test lint

export AIRFLOW_UID ?= $(shell id -u)
# Default target
help:
	@echo "BTC/USDT 1-Second Analytics Platform - CLI Shortcuts"
	@echo "----------------------------------------------------"
	@echo "Setup & Lifecycle:"
	@echo "  make init          - Create .env, local data/ lake folders, and setup pre-commit"
	@echo "  make build         - Build custom Airflow, dbt, and Kafka Producer images"
	@echo "  make up-full       - Start the entire platform (all layers)"
	@echo "  make up-stream     - Start Speed Layer only (Kafka + WS Producer + Spark Streaming)"
	@echo "  make up-orch       - Start Orchestration Layer (Postgres + Airflow + Spark + Trino)"
	@echo "  make up-analytics  - Start Analytics Layer (Trino + dbt Workspace)"
	@echo "  make down          - Stop all running containers"
	@echo "  make clean         - Stop containers and wipe volumes/checkpoints"
	@echo ""
	@echo "Development & Execution:"
	@echo "  make spark-init    - Initialize the empty partitioned Silver Delta table once"
	@echo "  make spark-batch   - Ingest explicit CSVs via INPUT_FILES='/opt/spark/data/bronze/historical/*.csv'"
	@echo "  make verify-adls   - Verify Spark + Delta connectivity to Azure ADLS Gen2"
	@echo "  make dbt-shell     - Open interactive bash shell inside dbt-workspace"
	@echo "  make dbt-run       - Execute dbt models against Trino"
	@echo "  make dbt-test      - Execute routine dbt data quality tests (excludes tag:full_scan)"
	@echo "  make dbt-test-full - Execute all dbt tests including tag:full_scan"
	@echo "  make test          - Run local pytest unit tests"
	@echo "  make lint          - Run pre-commit formatting checks across all files"

# 1. Project Initialization
ensure-dirs:
	# silver/, gold/, and metastore/ are created by spark-worker/Trino with shared DATA_GID setgid permissions
	# so host 0755 ownership does not block Trino (uid=1000) writes when running analytics alone.
	mkdir -p data/bronze/historical data/checkpoints
	mkdir -p airflow/dags airflow/logs airflow/plugins airflow/config trino/etc/catalog

init: ensure-dirs
	@if [ ! -f .env ]; then cp .env.example .env && echo "Created .env from .env.example"; fi
	# silver/ and gold/ are created by spark-worker/Trino with shared DATA_GID setgid permissions
	# so host 0755 ownership does not block Trino (uid=1000) writes when running analytics alone.
	mkdir -p data/bronze data/checkpoints
	mkdir -p airflow/dags airflow/logs airflow/plugins airflow/config trino/etc/catalog
	@echo "Local Medallion data lake directories initialized."
	pip install "apache-airflow==2.10.2" "pendulum==3.0.0" "pre-commit>=3.7.0" "pytest>=8.0.0" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.2/constraints-3.11.txt"
	pip install -r requirements-dev.txt
	pre-commit install
	@echo "Dev dependencies installed and pre-commit hooks activated."

# 2. Docker Builds & Profile Management
build:
	docker compose --profile full-stack build

up-full: ensure-dirs
	docker compose --profile full-stack up -d

up-stream: ensure-dirs
	docker compose --profile streaming up -d

up-orch: ensure-dirs
	@echo "Setting open permissions for Docker volumes..."
	chmod 777 airflow/logs airflow/plugins airflow/config
	@echo "Starting orchestration layer..."
	docker compose --profile orchestration up -d

up-analytics: ensure-dirs
	docker compose --profile analytics up -d

down:
	docker compose --profile full-stack --profile batch down

logs:
	docker compose logs -f --tail=100

clean:
	docker compose --profile full-stack --profile batch down -v
	rm -rf data/checkpoints/*

# 3. Spark & dbt Operations
spark-init:
	docker compose --profile batch run --rm spark-batch-job --initialize-empty-table

spark-batch:
	@if [ -z "$(INPUT_FILES)" ] && [ -z "$$SPARK_BATCH_INPUT_FILES" ]; then \
		echo "Usage: make spark-batch INPUT_FILES='/opt/spark/data/bronze/historical/BTCUSDT-1s-2026-11-01.csv'" >&2; \
		exit 2; \
	fi
	@if [ -n "$(INPUT_FILES)" ]; then \
		docker compose --profile batch run --rm spark-batch-job --input-files $(INPUT_FILES); \
	else \
		docker compose --profile batch run --rm spark-batch-job; \
	fi

verify-adls: ensure-dirs
	docker compose --profile batch run --rm --entrypoint /bin/bash spark-batch-job -c 'exec /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-azure:3.3.4 --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" --conf "spark.sql.session.timeZone=UTC" /opt/spark/jobs/verify_adls_connection.py'

dbt-shell:
	docker exec -it btc-dbt-workspace bash

dbt-run:
	docker exec -it btc-dbt-workspace dbt run

dbt-test:
	docker exec -it btc-dbt-workspace dbt test --exclude tag:full_scan

dbt-test-full:
	docker exec -it btc-dbt-workspace dbt test --vars '{"full_test": true}'

# 4. Testing & Governance
test:
	pytest tests/ -v

lint:
	pre-commit run --all-files
