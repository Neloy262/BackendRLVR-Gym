.PHONY: setup up down logs seed-templates test-smoke test-reset test-oracles test-antihack test lint eval plot

UV := CONDA_PREFIX= uv
PYTHON := .venv/bin/python
PYTEST := .venv/bin/pytest
RUFF := .venv/bin/ruff

setup:
	$(UV) venv --python 3.12 .venv
	$(UV) pip install --python $(PYTHON) -e ".[dev]"

init-worktree:
	mkdir -p .worktrees/agent_app
	cp -R app/. .worktrees/agent_app/

up:
	mkdir -p .worktrees/agent_app
	@if [ ! -f .worktrees/agent_app/alembic.ini ]; then cp -R app/. .worktrees/agent_app/; fi
	docker compose up -d --build --wait

down:
	docker compose down -v --remove-orphans

logs:
	docker compose logs -f --tail=100

migrate-base:
	docker exec rlvr-agent-sandbox alembic upgrade head

seed-templates:
	$(PYTHON) -m rlvr_gym.reset_manager --seed-templates

test-smoke:
	docker exec rlvr-agent-sandbox alembic upgrade head
	docker exec rlvr-agent-sandbox pytest -q tests/test_smoke.py

test-reset:
	$(PYTEST) -v tests/test_fast_reset.py

test-oracles:
	$(PYTEST) -v tests/test_oracle_solutions.py

test-antihack:
	$(PYTEST) -v tests/test_anti_hack.py

test:
	$(PYTEST) -v

lint:
	$(RUFF) check .

eval:
	$(PYTHON) -m eval.agent_runner --mode scripted --episodes 3 --output eval/results/rollouts.jsonl
	$(PYTHON) -m eval.export_rlvr_dataset --input eval/results/rollouts.jsonl --output eval/results/rlvr_dataset.jsonl
	$(PYTHON) -m eval.plot_leaderboard --input eval/results/rollouts.jsonl --output-dir eval/results
