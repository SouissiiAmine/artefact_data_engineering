.DEFAULT_GOAL := help
RUN := docker compose run --rm --no-deps -T airflow-scheduler

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-10s %s\n", $$1, $$2}'

up: ## Build and start everything; the pipeline starts by itself
	docker compose up -d --build

status: ## State of the DAG runs
	docker compose exec -T airflow-scheduler airflow dags list-runs taxi_trips_medallion

rerun: ## Re-run the whole period (clears every DAG run)
	docker compose exec -T airflow-scheduler airflow tasks clear -y taxi_trips_medallion

logs: ## Follow the scheduler logs (tasks run there)
	docker compose logs -f airflow-scheduler

test: ## Unit tests (PySpark transforms, ingestion checks)
	$(RUN) bash -c "cd /opt/airflow && pytest"

lint: ## Ruff
	$(RUN) bash -c "cd /opt/airflow && ruff check --no-cache src jobs dags tests"

download: ## Optional: build a verified local snapshot of the raw data (needs python3 only)
	python3 scripts/download_taxi_trips.py --start 2023-01-01 --end 2023-04-01

down: ## Stop the stack, keep the data
	docker compose down

clean: ## Stop the stack and delete all its data (volumes)
	docker compose down -v
