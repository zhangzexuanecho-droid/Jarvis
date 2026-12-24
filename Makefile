UV ?= uv
SERVICES_TARGET := $(wildcard services)

.PHONY: install lint typecheck test check up down logs

install:
	$(UV) sync --all-packages --all-groups

lint:
	$(UV) run ruff check .
	$(UV) run ruff format --check .

typecheck:
	$(UV) run mypy --strict packages $(SERVICES_TARGET) tests

test:
	$(UV) run pytest

check: lint typecheck test

up:
	docker compose --env-file infra/env/.env.infra -f infra/docker-compose.yml up --build -d

down:
	docker compose --env-file infra/env/.env.infra -f infra/docker-compose.yml down

logs:
	docker compose --env-file infra/env/.env.infra -f infra/docker-compose.yml logs -f
