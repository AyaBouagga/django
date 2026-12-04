.PHONY: help setup up down shell produce bronze silver gold pipeline show lint format test

APP = docker compose exec app

help:       ## Show available commands
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

setup:      ## Create .env from the template (set PII_SALT afterwards)
	@test -f .env || cp .env.example .env

up: setup   ## Start Kafka and the app container
	docker compose up -d --build

down:       ## Stop all services
	docker compose down

shell:      ## Open a shell in the app container
	$(APP) bash

produce:    ## Send simulated bookstore sessions to Kafka, e.g. make produce SESSIONS=500
	$(APP) python -m generator.producer --sessions $(or $(SESSIONS),200)

bronze:     ## Kafka -> bronze Delta table (processes what is available, then stops)
	$(APP) python -m lakehouse.bronze --once

silver:     ## bronze -> silver: parse, validate, deduplicate, pseudonymise PII (MERGE)
	$(APP) python -m lakehouse.silver --once

gold:       ## silver -> gold business tables
	$(APP) python -m lakehouse.gold

pipeline: bronze silver gold  ## Run the three layers in order

show:       ## Print the gold tables
	$(APP) python -m lakehouse.show

lint:       ## Run the linter and the formatting check
	ruff check . && ruff format --check .

format:     ## Format the code
	ruff format . && ruff check --fix .

test:       ## Run the tests (Spark tests need Java 17)
	pytest -q
