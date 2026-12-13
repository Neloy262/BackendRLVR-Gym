"""Validation suite: every unpatched task must score 0.0 and every oracle.patch must score 1.0."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from rlvr_gym.env import BackendOpsEnv
from rlvr_gym.reset_manager import FastResetManager
from tasks.registry import get_registry

REGISTRY = get_registry()
ALL_TASK_IDS = REGISTRY.list_task_ids()


@pytest.fixture(scope="module")
def env() -> BackendOpsEnv:
    mgr = FastResetManager()
    mgr.seed_all_templates()
    mgr.close()

    environment = BackendOpsEnv(reward_mode="binary")
    yield environment
    environment.close()


def test_registry_has_16_tasks_with_10_train_6_test() -> None:
    errors = REGISTRY.validate_all()
    assert errors == [], f"Registry validation errors: {errors}"
    assert len(ALL_TASK_IDS) == 16
    assert len(REGISTRY.list_task_ids(split="train")) == 10
    assert len(REGISTRY.list_task_ids(split="test")) == 6


@pytest.mark.parametrize("task_id", ALL_TASK_IDS)
def test_unpatched_task_scores_zero(env: BackendOpsEnv, task_id: str) -> None:
    """Submitting without fixing the injected fault must score 0.0 on the hidden grader."""
    obs, info = env.reset(seed=101, options={"task_id": task_id})
    assert obs["prompt"]
    assert info["task_id"] == task_id

    _, reward, terminated, truncated, step_info = env.step({"tool": "submit"})
    assert terminated is True
    assert truncated is False
    report = step_info["grade_report"]
    assert report["guardrails"]["passed"] is True, f"{task_id} verifier/guardrail error: {report}"
    assert report["subchecks"]["service_healthy"] is True, f"{task_id} service failed to boot: {report}"
    assert reward == 0.0, f"{task_id} unexpectedly passed unpatched! report={report}"
    assert report["passed"] is False


@pytest.mark.parametrize("task_id", ALL_TASK_IDS)
def test_oracle_solution_scores_one(env: BackendOpsEnv, task_id: str) -> None:
    """Applying the golden oracle.patch must pass all hidden checks and score 1.0."""
    spec = REGISTRY.get(task_id)
    env.reset(seed=202, options={"task_id": task_id})

    oracle_text = Path(spec.oracle_patch).read_text(encoding="utf-8")
    proc = subprocess.run(
        ["git", "apply", "--whitespace=nowarn", "-"],
        input=oracle_text,
        cwd=str(env.config.agent_worktree),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"{task_id}: failed to apply oracle.patch: {proc.stderr}"

    _, reward, terminated, truncated, step_info = env.step({"tool": "submit"})
    assert terminated is True
    assert truncated is False
    report = step_info["grade_report"]
    assert report["guardrails"]["passed"] is True, f"{task_id} guardrail failure: {report}"
    assert report["passed"] is True, (
        f"{task_id} oracle failed! error={report.get('error')}\noutput={report.get('grader_output')}"
    )
    assert reward == 1.0, f"{task_id} oracle reward={reward} != 1.0"
