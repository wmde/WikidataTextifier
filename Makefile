SUDO ?= sudo
COMPOSE = docker compose -f docker-compose.yml
DATA_DIR := ./data
UNIT_TEST_CMD := uv run pytest -q tests/unit
INTEGRATION_TEST_CMD := uv run pytest -q tests/integration
LINT_CMD := uv run ruff check .

.PHONY: help all build up logs down re wipe test test-unit test-integration lint re

help: ## Show available targets
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

all: help

build: ## Build the stack
	@echo "Building the stack"
	$(COMPOSE) build

up: ## Build and start the stack
	@echo "Building and starting all containers"
	$(COMPOSE) up -d --build

logs: ## Show the container logs
	@echo "Fetching the logs..."
	$(COMPOSE) logs

down: ## Stop the stack and remove containers (wipes named volumes too)
	@echo "Stopping all containers"
	$(COMPOSE) down

wipe: ## Wipe state that can complicate rebuilds (requires sudo)
	@echo "Cleaning up everything (containers, volumes, images, data directories)"
	@echo "Stopping containers..."
	$(COMPOSE) down -v --remove-orphans
	$(SUDO) rm -rf $(DATA_DIR)
	@echo "Wiped $(DATA_DIR) (mysql datadir, wikibase config, app data)."

re: down wipe up ## Full reset: stop, wipe state, rebuild and start
	@echo "Full reset: stop, wipe state, rebuild and start"

test: test-unit test-integration ## Run unit tests, then integration tests
	@echo "Running unit tests, then integration tests"

test-unit: ## Unit tests (no running stack needed)
	@echo "Running unit tests..."
	$(COMPOSE) run --rm --no-deps wdtextifier sh -c "$(UNIT_TEST_CMD)"

test-integration: ## Integrations tests (needs the whole stack to be running)
	@echo "Running integration tests..."
	$(COMPOSE) exec wdtextifier sh -c "$(INTEGRATION_TEST_CMD)"

lint: ## Ruff lint inside the container
	@echo "Running the linter..."
	$(COMPOSE) run --rm --no-deps wdtextifier sh -c "$(LINT_CMD)"