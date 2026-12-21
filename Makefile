# lian and lian2: development entry points. `make` and `make help` list the
# targets. Everything runs through uv so that one lock file decides the tools.

.DEFAULT_GOAL := help

UV ?= uv

.PHONY: help install build test test-lian test-lian2 test-extras format format-check lint \
	vet check clean

help: ## Show this help, one line per target
	@awk 'BEGIN { FS = ":.*##" } /^[a-zA-Z0-9_-]+:.*##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

install: ## Create .venv with both packages and the dev tools (idempotent)
	$(UV) sync

build: install ## Build lian2 and the legacy lian distribution into dist/
	$(UV) build --package lian2 --out-dir $(CURDIR)/dist/lian2
	$(UV) build lian --out-dir $(CURDIR)/dist/lian

test: test-lian test-lian2 ## Run the tests of both packages

test-lian: install ## Run the tests of the legacy package
	$(UV) run --no-sync pytest

test-lian2: install ## Run the tests of lian2
	$(UV) run --no-sync pytest -c lian2/pyproject.toml lian2/tests

test-extras: ## Install the optional extras and run their tests
	$(UV) sync --group extras
	$(UV) run --no-sync pytest -c lian2/pyproject.toml lian2/tests/extras

format: install ## Format both packages with isort and black
	$(UV) run --no-sync isort --py 27 --profile black --skip env --skip venv --skip .venv lian
	$(UV) run --no-sync isort --py 39 --profile black --skip env --skip venv --skip .venv lian2
	$(UV) run --no-sync black -S -l 160 --extend-exclude '/env/' --extend-exclude '/venv/' --extend-exclude '/.venv/' ./

format-check: install ## Fail when either package is not formatted
	$(UV) run --no-sync isort --py 27 --profile black --skip env --skip venv --skip .venv --check-only lian
	$(UV) run --no-sync isort --py 39 --profile black --skip env --skip venv --skip .venv --check-only lian2
	$(UV) run --no-sync black --check -S -l 160 --extend-exclude '/env/' --extend-exclude '/venv/' --extend-exclude '/.venv/' ./

lint: install ## Lint lian2 with ruff
	$(UV) run --no-sync ruff check lian2

vet: install ## Type-check lian2 with ty
	$(UV) run --no-sync ty check lian2

check: format-check lint vet test ## Run what CI runs: format, lint, types, tests

clean: ## Remove build output and caches; .venv is kept
	rm -rf dist build lian2/dist lian/build lian/dist lian.egg-info lian/src/lian.egg-info .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -not -path './.venv/*' -prune -exec rm -rf {} +
