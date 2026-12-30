.DEFAULT_GOAL := help
.PHONY: help check phase-check up down app eval-smoke eval-dev eval-holdout

help: ## Show this list
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "%-14s %s\n", $$1, $$2}'

check: ## Lint, type check and unit tests (no network, no LLM cost)
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy src
	LLM_MODE=mock uv run pytest -q -m "not live"

phase-check: ## Acceptance cases: make phase-check PHASE=1 [CASE=P1-2]
	@test -n "$(PHASE)" || { echo "Usage: make phase-check PHASE=1 [CASE=P1-2]"; exit 1; }
	@python3 scripts/phase_check.py --phase $(PHASE) $(if $(CASE),--case $(CASE))

up: ## Start local services
	docker compose up -d --wait

down: ## Stop local services
	docker compose down

app: ## API and worker on this machine, Ctrl-C stops both
	@trap 'kill 0' EXIT; uv run --no-sync doco worker & uv run --no-sync doco serve & wait

eval-smoke: ## 5 dev cases with the live LLM
	LLM_MODE=live uv run doco eval --split dev --smoke

eval-dev: ## All 37 dev cases with the live LLM
	LLM_MODE=live uv run doco eval --split dev

eval-holdout: ## 18 hidden cases. Run by the project owner only
	LLM_MODE=live uv run doco eval --split holdout
