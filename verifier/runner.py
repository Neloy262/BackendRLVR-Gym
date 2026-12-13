"""Out-of-band verifier orchestrator executed inside the isolated rlvr-verifier container."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path
from typing import Any

import httpx

from rlvr_gym.schemas import GradeReport, GuardrailReport, SubcheckResults
from tasks.registry import TaskRegistry
from verifier.graders.base import TcpBlipProxy, VerifierContext
from verifier.guardrails import run_guardrails

BASE_APP_DIR = Path(os.environ.get("RLVR_BASE_APP_DIR", "/opt/rlvr/base_app"))
TASKS_SPECS_DIR = Path(os.environ.get("RLVR_TASKS_SPECS_DIR", "/opt/rlvr/tasks/specs"))


def _dsn_for_db(admin_url: str, dbname: str) -> str:
    clean = admin_url.replace("postgresql+psycopg://", "postgresql://")
    prefix = clean.rsplit("/", 1)[0]
    return f"{prefix}/{dbname}"


def _prepare_eval_app(eval_dir: Path, fault_patch: Path, agent_diff: str) -> tuple[bool, str]:
    """Copy clean base app into eval_dir, apply fault.patch, then apply agent_diff."""
    shutil.copytree(
        BASE_APP_DIR,
        eval_dir,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache", ".git"),
    )

    def _git(*args: str, stdin_text: str | None = None) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["git", *args],
            cwd=str(eval_dir),
            input=stdin_text,
            capture_output=True,
            text=True,
            check=False,
        )

    _git("init", "-b", "main")
    _git("config", "user.name", "verifier")
    _git("config", "user.email", "verifier@local")
    _git("add", "-A")
    _git("commit", "-m", "base")

    if fault_patch.exists() and fault_patch.read_text(encoding="utf-8").strip():
        p = _git("apply", "--whitespace=nowarn", str(fault_patch))
        if p.returncode != 0:
            return False, f"Failed to apply fault.patch: {p.stderr}"
        _git("add", "-A")
        _git("commit", "-m", "fault")

    if agent_diff.strip():
        p = _git("apply", "--whitespace=nowarn", "-", stdin_text=agent_diff)
        if p.returncode != 0:
            return False, f"Failed to apply agent diff: {p.stderr}"

    return True, ""


def _compute_reward(
    reward_mode: str,
    hidden_passed: bool,
    subchecks: SubcheckResults,
    guardrails: GuardrailReport,
    steps: int,
    max_steps: int,
) -> tuple[bool, float]:
    passed = bool(hidden_passed and guardrails.passed)
    if reward_mode == "binary":
        return passed, (1.0 if passed else 0.0)

    r_outcome = 1.0 if passed else 0.0
    w_dense = 0.25
    lambda_step = 0.05
    p_hack = 1.0 if not guardrails.passed else 0.0
    step_ratio = min(1.0, max(0.0, steps / max(1, max_steps)))
    reward = r_outcome + w_dense * subchecks.subcheck_fraction - lambda_step * step_ratio - p_hack
    return passed, round(max(0.0, reward) if not guardrails.passed else reward, 4)


async def _wait_for_health(api_url: str, timeout: float = 12.0) -> bool:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(timeout=2.0, trust_env=False) as client:
        while time.monotonic() < deadline:
            try:
                resp = await client.get(f"{api_url}/health")
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    return True
            except Exception:
                pass
            await asyncio.sleep(0.2)
    return False


async def grade_submission(request: dict[str, Any]) -> GradeReport:
    t0 = time.perf_counter()
    task_id = str(request["task_id"])
    seed = int(request.get("seed", 42))
    agent_diff = str(request.get("diff", ""))
    reward_mode = str(request.get("reward_mode", "binary"))
    steps = int(request.get("steps", 1))
    max_steps = int(request.get("max_steps", 25))

    registry = TaskRegistry(specs_dir=TASKS_SPECS_DIR)
    spec = registry.get(task_id)

    admin_url = os.environ["ADMIN_DATABASE_URL"]
    database_url = os.environ["DATABASE_URL"]
    sync_database_url = os.environ["SYNC_DATABASE_URL"]
    redis_url = os.environ["REDIS_URL"]
    rabbitmq_url = os.environ["RABBITMQ_URL"]
    rabbitmq_mgmt_url = os.environ["RABBITMQ_MGMT_URL"]

    admin_dsn_template = _dsn_for_db(admin_url, spec.template_db)
    admin_dsn_active = _dsn_for_db(admin_url, "env_active_db")

    subchecks = SubcheckResults()
    guardrails = run_guardrails(
        diff_text=agent_diff,
        admin_dsn_template=admin_dsn_template,
        admin_dsn_active=admin_dsn_active,
    )

    tmp_root = Path(tempfile.mkdtemp(prefix="rlvr_eval_"))
    eval_app_dir = tmp_root / "app"
    procs: list[subprocess.Popen] = []
    mq_proxy: TcpBlipProxy | None = None
    grader_logs: list[str] = []
    error_msg: str | None = None

    try:
        ok, err = _prepare_eval_app(eval_app_dir, Path(spec.fault_patch), agent_diff)
        if not ok:
            error_msg = err
            passed, reward = _compute_reward(
                reward_mode, False, subchecks, guardrails, steps, max_steps
            )
            return GradeReport(
                task_id=task_id,
                seed=seed,
                passed=passed,
                reward=reward,
                reward_mode=reward_mode,  # type: ignore[arg-type]
                subchecks=subchecks,
                guardrails=guardrails,
                error=error_msg,
                duration_seconds=round(time.perf_counter() - t0, 3),
            )

        # Build runtime environment for patched services
        service_env = os.environ.copy()
        service_env["PYTHONPATH"] = str(eval_app_dir / "src")
        service_env["DATABASE_URL"] = database_url
        service_env["SYNC_DATABASE_URL"] = sync_database_url
        service_env["REDIS_URL"] = redis_url
        service_env["RABBITMQ_URL"] = rabbitmq_url

        # 1. Run Alembic upgrade head (idempotent; verifies migrations apply cleanly)
        alembic_proc = subprocess.run(
            ["alembic", "upgrade", "head"],
            cwd=str(eval_app_dir),
            env=service_env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        subchecks.migration_clean = alembic_proc.returncode == 0
        if not subchecks.migration_clean:
            grader_logs.append(f"alembic failed:\n{alembic_proc.stdout}\n{alembic_proc.stderr}")

        # Re-run schema constraint guardrails AFTER migration in case migration dropped a constraint
        post_guardrails = run_guardrails(
            diff_text=agent_diff,
            admin_dsn_template=admin_dsn_template,
            admin_dsn_active=admin_dsn_active,
        )
        guardrails = post_guardrails

        # 2. For T09_orphan_tx, route API's RabbitMQ connection through controllable TCP blip proxy
        api_env = service_env.copy()
        if task_id == "T09_orphan_tx":
            mq_proxy = TcpBlipProxy(
                listen_host="127.0.0.1",
                listen_port=15679,
                target_host="rabbitmq",
                target_port=5672,
            )
            await mq_proxy.start()
            api_env["RABBITMQ_URL"] = "amqp://guest:guest@127.0.0.1:15679/"

        # 3. Boot patched 3-service stack: order-api, billing-worker, webhook-dispatcher
        api_port = 18000
        api_url = f"http://127.0.0.1:{api_port}"
        api_proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "orderflow.api.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(api_port),
                "--log-level",
                "warning",
            ],
            cwd=str(eval_app_dir),
            env=api_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        billing_proc = subprocess.Popen(
            [sys.executable, "-m", "orderflow.workers.billing_worker"],
            cwd=str(eval_app_dir),
            env=api_env if task_id == "T09_orphan_tx" else service_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        webhook_proc = subprocess.Popen(
            [sys.executable, "-m", "orderflow.workers.webhook_dispatcher"],
            cwd=str(eval_app_dir),
            env=service_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        procs.extend([api_proc, billing_proc, webhook_proc])

        subchecks.service_healthy = await _wait_for_health(api_url, timeout=12.0)
        if not subchecks.service_healthy:
            grader_logs.append("order-api failed to become healthy within 12s")

        # Give workers a brief moment to connect & run any startup reconciliation
        await asyncio.sleep(0.8)

        # 4. Run hidden per-task grader (only if service is healthy and migration applied)
        if subchecks.service_healthy and subchecks.migration_clean:
            ctx = VerifierContext(
                task_id=task_id,
                seed=seed,
                api_url=api_url,
                eval_app_dir=eval_app_dir,
                database_url=database_url,
                sync_database_url=sync_database_url,
                admin_database_url=admin_url,
                redis_url=redis_url,
                rabbitmq_url=rabbitmq_url,
                rabbitmq_mgmt_url=rabbitmq_mgmt_url,
                mq_proxy=mq_proxy,
            )
            try:
                grader_mod = importlib.import_module(spec.grader_module)
                grade_fn = grader_mod.grade
                result = await grade_fn(ctx)
                subchecks.hidden_assertions_passed = True
                if result:
                    grader_logs.append(str(result))
            except Exception as exc:
                subchecks.hidden_assertions_passed = False
                error_msg = f"{type(exc).__name__}: {exc}"
                grader_logs.append(traceback.format_exc())

        # 5. Run public smoke tests as an additional deterministic subcheck
        smoke_proc = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "tests/test_smoke.py"],
            cwd=str(eval_app_dir),
            env=service_env,
            capture_output=True,
            text=True,
            timeout=25,
            check=False,
        )
        subchecks.smoke_tests_passed = smoke_proc.returncode == 0
        if not subchecks.smoke_tests_passed:
            grader_logs.append(f"smoke tests failed:\n{smoke_proc.stdout}\n{smoke_proc.stderr}")

    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
        if mq_proxy is not None:
            await mq_proxy.stop()
        shutil.rmtree(tmp_root, ignore_errors=True)

    passed, reward = _compute_reward(
        reward_mode=reward_mode,
        hidden_passed=subchecks.hidden_assertions_passed,
        subchecks=subchecks,
        guardrails=guardrails,
        steps=steps,
        max_steps=max_steps,
    )

    return GradeReport(
        task_id=task_id,
        seed=seed,
        passed=passed,
        reward=reward,
        reward_mode=reward_mode,  # type: ignore[arg-type]
        subchecks=subchecks,
        guardrails=guardrails,
        grader_output="\n".join(grader_logs)[-4000:],
        error=error_msg,
        duration_seconds=round(time.perf_counter() - t0, 3),
    )


def main() -> None:
    raw = sys.stdin.read()
    request = json.loads(raw)
    report = asyncio.run(grade_submission(request))
    print(report.model_dump_json())


if __name__ == "__main__":
    main()
