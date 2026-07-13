.PHONY: init up down logs test

init:
	@if [ ! -f .env ]; then cp .env.example .env; fi
	docker compose up airflow-init

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f airflow-scheduler

test:
	python -m compileall dags pipeline

