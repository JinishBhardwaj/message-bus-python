.PHONY: help lint format typecheck test check build clean broker-up broker-down up down

.DEFAULT_GOAL := help

# NOTE: the entire test suite (`make test`) is mocked -- 201 tests, no live
# broker anywhere. `broker-up` / `broker-down` are a local-dev convenience
# only (for manually poking the library against a real RabbitMQ); they are
# never required to run the automated suite or CI.

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

lint: ## Run ruff (check only)
	uv run ruff check .

format: ## Auto-format code (ruff format)
	uv run ruff format .

typecheck: ## Run mypy --strict
	uv run mypy --strict src

test: ## Run unit tests (pytest, no broker needed)
	uv run pytest

check: lint typecheck test ## Run the full CI sequence (lint + typecheck + test)

build: ## Build sdist + wheel (uv build)
	uv build

clean: ## Remove build/test artifacts (dist, build, egg-info, caches)
	rm -rf dist build *.egg-info .pytest_cache .mypy_cache .ruff_cache

broker-up: ## Start local RabbitMQ dev broker
	docker compose up -d
	@echo "Waiting for rabbitmq to become healthy..."
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' $$(docker compose ps -q rabbitmq) 2>/dev/null)" = "healthy" ]; do \
		sleep 1; \
	done
	@echo "rabbitmq is healthy."

broker-down: ## Stop + remove the dev broker
	docker compose down -v

up: broker-up ## Alias for broker-up
down: broker-down ## Alias for broker-down
