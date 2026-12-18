# FraudGuard : commandes usuelles (à lancer depuis WSL2 / Linux / macOS)
PYTHON ?= python3.11
VENV   := .venv
BIN    := $(VENV)/bin
COMPOSE := docker compose --env-file .env

.PHONY: help setup env up-core up-ui check up-ml up-orch up-viz up-gov up-app api vapid-key down ps test lint format clean

help: ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-10s %s\n", $$1, $$2}'

setup: env ## Crée le venv et installe fraudguard en mode éditable (+ dépendances de dev)
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --upgrade pip
	$(BIN)/pip install -e ".[dev]"

env: ## Crée .env à partir de .env.example s'il n'existe pas
	@test -f .env || (cp .env.example .env && echo ".env créé : pensez à changer PII_SALT")

up-core: env ## Kafka, Kafka Connect/Debezium, PostgreSQL, MinIO
	$(COMPOSE) --profile core up -d

up-ui: env ## Kafka UI (optionnel, port 8085)
	$(COMPOSE) --profile core --profile ui up -d

check: ## Vérifie les services lancés (santé, tests fonctionnels, mémoire)
	bash scripts/check_infra.sh

up-ml: env ## Serveur MLflow
	$(COMPOSE) --profile core --profile ml up -d

up-orch: env ## Airflow (LocalExecutor)
	$(COMPOSE) --profile core --profile orchestration up -d

up-viz: env ## Superset, Prometheus, Grafana
	$(COMPOSE) --profile core --profile viz up -d

up-gov: env ## OpenMetadata (à lancer SEUL : arrêter les autres profils avant)
	$(COMPOSE) --profile gov up -d

up-app: env ## Application (API + PWA) en conteneur, port 8070
	$(COMPOSE) --profile core --profile app up -d

api: ## Application (API + PWA) en local : http://localhost:8070
	$(BIN)/python -m fraudguard.api --host 0.0.0.0

vapid-key: ## Génère la clé VAPID des notifications push (à copier dans .env)
	$(BIN)/python -m fraudguard.api.services.push

down: ## Arrête tous les profils
	$(COMPOSE) --profile core --profile ui --profile ml --profile orchestration --profile viz --profile gov --profile app down

ps: ## État des conteneurs
	$(COMPOSE) ps

test: ## Lance les tests pytest
	$(BIN)/pytest

lint: ## Vérifie le style avec ruff
	$(BIN)/ruff check src tests dags
	$(BIN)/ruff format --check src tests dags

format: ## Formate le code avec ruff
	$(BIN)/ruff check --fix src tests dags
	$(BIN)/ruff format src tests dags

clean: ## Supprime caches et artefacts locaux
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
