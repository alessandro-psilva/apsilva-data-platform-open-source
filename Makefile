.PHONY: up down restart reset ps logs-connect logs-airflow psql \
        wait-airflow wait-connect trigger-dag dag-status demo

up:
	docker compose up -d --build

down:
	docker compose down

# Quick restart, keeps all data (Postgres/S3/Airflow metadata untouched).
# Use after a docker-compose.yml/Dockerfile change.
restart: down up

# Full clean slate: wipes Postgres, MinIO and Airflow metadata volumes and
# rebuilds. Run this before a fresh evidence-collection pass so screenshots
# reflect a single clean pipeline run instead of accumulated test data.
reset:
	docker compose down -v
	docker compose up -d --build

ps:
	docker compose ps

logs-connect:
	docker compose logs -f connect

logs-airflow:
	docker compose logs -f airflow-scheduler airflow-webserver

psql:
	docker compose exec postgres psql -U $${POSTGRES_USER:-postgres} -d $${POSTGRES_DB:-tesouro_direto}

# Block until the Airflow webserver answers, so scripted runs don't race
# a still-starting stack (airflow-init -> webserver takes ~30-60s on `reset`).
wait-airflow:
	@echo "Waiting for Airflow webserver..."
	@timeout 180 bash -c 'until curl -sf http://localhost:8090/health >/dev/null 2>&1; do sleep 3; done'
	@echo "Airflow is up: http://localhost:8090"

# Block until Kafka Connect's REST API answers, so register_connectors
# doesn't race a still-starting broker/schema-registry/connect chain.
wait-connect:
	@echo "Waiting for Kafka Connect..."
	@timeout 180 bash -c 'until curl -sf http://localhost:8083/connectors >/dev/null 2>&1; do sleep 3; done'
	@echo "Kafka Connect is up: http://localhost:8083"

trigger-dag: wait-airflow wait-connect
	docker compose exec airflow-scheduler airflow dags trigger tesouro_direto_pipeline

# Snapshot of the most recent DAG runs and their state/duration.
dag-status:
	docker compose exec airflow-scheduler airflow dags list-runs -d tesouro_direto_pipeline

# One command, clean full run: wipes all data, brings the stack back up,
# waits for Airflow + Kafka Connect, and triggers the pipeline. Watch
# progress at http://localhost:8090, then collect screenshots per the
# README checklist once `make dag-status` shows the run as "success".
demo: reset wait-airflow wait-connect trigger-dag
	@echo "Pipeline triggered. Watch it at http://localhost:8090 or run: make dag-status"
