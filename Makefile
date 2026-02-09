.PHONY: up down build test lint typecheck logs status restart clean shell redis-cli help

# ── Run ─────────────────────────────────────────────────────────────
up:                  ## Start RPC Pooler + Redis
	docker compose up -d --build

down:                ## Stop everything
	docker compose down

restart:             ## Rebuild and restart
	docker compose down
	docker compose up -d --build

logs:                ## Tail logs
	docker compose logs -f rpc-pooler

status:              ## Show running containers
	docker compose ps

# ── Test & Lint (all run inside Docker) ─────────────────────────────
test:                ## Run tests
	docker compose -f docker-compose.test.yml run --rm --build test pytest -v --tb=short

lint:                ## Run linter
	docker compose -f docker-compose.test.yml run --rm --build test ruff check src/ tests/

typecheck:           ## Run type checker
	docker compose -f docker-compose.test.yml run --rm --build test mypy src/

# ── Utilities ───────────────────────────────────────────────────────
clean:               ## Remove containers, volumes, images
	docker compose down -v --rmi local
	docker compose -f docker-compose.test.yml down --rmi local

shell:               ## Open a shell in the running pooler container
	docker compose exec rpc-pooler /bin/bash

redis-cli:           ## Open Redis CLI
	docker compose exec redis redis-cli

help:                ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'
