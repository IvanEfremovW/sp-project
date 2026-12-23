.PHONY: up down logs ps test lint load-stop load-start load scale2 e2e

up:
	docker compose up --build -d

down:
	docker compose down -v

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

test:
	uv run pytest

lint:
	uv run ruff check .

load-stop:
	docker compose stop generator

load-start:
	docker compose --profile load up -d load-generator

load:
	docker compose stop generator
	docker compose --profile load up -d load-generator

scale2:
	docker compose up -d --no-build --scale spark-worker=2 --force-recreate processor spark-worker

e2e:
	uv run python scripts/acceptance_check.py
