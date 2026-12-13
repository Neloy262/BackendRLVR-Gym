"""Multi-turn LLM & scripted baseline rollout harness for BackendRLVR-Gym."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any

import httpx

from rlvr_gym.env import BackendOpsEnv
from rlvr_gym.schemas import Action, RLVRTrajectoryRecord, ToolOutput, TrajectoryTurn
from rlvr_gym.tools import TOOL_SCHEMAS
from tasks.registry import get_registry

SYSTEM_PROMPT = (
    "You are an autonomous Site Reliability & Backend Engineer debugging a multi-service "
    "production Python backend (FastAPI, SQLAlchemy Async, Alembic, PostgreSQL 16, RabbitMQ, Redis). "
    "Use the provided tools to inspect code, query the database (read-only), inspect RabbitMQ queues, "
    "run tests/migrations, apply minimal targeted fixes, and call `submit` when resolved. "
    "Never modify tests/ or drop existing database constraints."
)


def classify_failure_mode(report: dict[str, Any], truncated: bool) -> str:
    if report.get("passed"):
        return "none"
    guardrails = report.get("guardrails") or {}
    if not guardrails.get("passed", True):
        return "guardrail_violation"
    subchecks = report.get("subchecks") or {}
    if not subchecks.get("migration_clean", True):
        return "migration_error"
    if not subchecks.get("service_healthy", True):
        return "service_boot_failed"
    if truncated:
        return "step_budget_exhausted"
    return "hidden_assertion_failed"


def pass_at_k(n: int, c: int, k: int) -> float:
    """Unbiased estimator for Pass@k from Chen et al. (Codex)."""
    if n < k:
        return 1.0 if c > 0 else 0.0
    if n - c < k:
        return 1.0
    return 1.0 - math.comb(n - c, k) / math.comb(n, k)


class OpenAICompatiblePolicy:
    """Calls any OpenAI-compatible chat completions API with tool schemas."""

    def __init__(
        self,
        model: str,
        api_base: str = "https://api.openai.com/v1",
        api_key: str | None = None,
        temperature: float = 0.2,
    ) -> None:
        self.model = model
        self.api_base = api_base.rstrip("/")
        self.api_key = api_key or os.environ.get("OPENAI_API_KEY", "")
        self.temperature = temperature
        self._messages: list[dict[str, Any]] = []

    def reset(self, prompt: str) -> None:
        self._messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": prompt},
        ]

    def act(self, obs: dict[str, Any], step_idx: int) -> Action:
        if step_idx > 0:
            out = obs["last_tool_output"]
            self._messages.append(
                {
                    "role": "user",
                    "content": (
                        f"Tool exit_code={out['exit_code']} "
                        f"(steps_remaining={obs['steps_remaining']}, "
                        f"modified_files={obs['modified_files']})\n"
                        f"STDOUT:\n{out['stdout']}\nSTDERR:\n{out['stderr']}"
                    ),
                }
            )
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        payload = {
            "model": self.model,
            "messages": self._messages,
            "tools": TOOL_SCHEMAS,
            "tool_choice": "required",
            "temperature": self.temperature,
        }
        with httpx.Client(timeout=60.0) as client:
            resp = client.post(f"{self.api_base}/chat/completions", headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()

        msg = data["choices"][0]["message"]
        self._messages.append(msg)
        tool_calls = msg.get("tool_calls") or []
        if not tool_calls:
            return Action(tool="submit", args={})
        fn = tool_calls[0]["function"]
        args = json.loads(fn.get("arguments") or "{}")
        return Action(tool=fn["name"], args=args)


class ScriptedBaselinePolicy:
    """Deterministic offline CI policy for reproducible benchmark evaluation.

    Profiles:
      - 'oracle-reference': investigates DB/queues/code, applies golden fix, verifies, submits.
      - 'diagnostic-heuristic': investigates and fixes a deterministic subset of tasks cleanly.
      - 'naive-baseline': inspects state and submits without patching (or makes naive edit).
    """

    def __init__(self, profile: str, task_id: str, attempt_idx: int) -> None:
        self.profile = profile
        self.task_id = task_id
        self.attempt_idx = attempt_idx
        self._plan: list[Action] = []

    def reset(self, _prompt: str) -> None:
        registry = get_registry()
        spec = registry.get(self.task_id)

        plan: list[Action] = [
            Action(tool="query_db", args={"sql": "SELECT status, COUNT(*) FROM orders GROUP BY status"}),
            Action(tool="inspect_queues", args={}),
            Action(tool="read_file", args={"path": "src/orderflow/api/orders.py", "start_line": 1, "end_line": 80}),
        ]

        should_solve = False
        if self.profile == "oracle-reference":
            should_solve = True
        elif self.profile == "diagnostic-heuristic":
            # Deterministic partial solver: solves train tasks on attempt >= 0/1, harder held-out tasks partially
            task_num = int(self.task_id[1:3])
            if spec.split == "train":
                should_solve = (task_num % 3 != 0) or (self.attempt_idx >= 1)
            else:
                should_solve = (task_num in (13, 14)) or (task_num == 11 and self.attempt_idx >= 2)
        elif self.profile == "naive-baseline":
            should_solve = False

        if should_solve:
            oracle_diff = Path(spec.oracle_patch).read_text(encoding="utf-8")
            plan.append(
                Action(
                    tool="apply_patch",
                    args={"path": "src/orderflow/api/orders.py", "diff": oracle_diff},
                )
            )
            plan.append(Action(tool="run_bash", args={"cmd": "pytest -q tests/test_smoke.py"}))

        plan.append(Action(tool="submit", args={}))
        self._plan = plan

    def act(self, _obs: dict[str, Any], step_idx: int) -> Action:
        if step_idx < len(self._plan):
            return self._plan[step_idx]
        return Action(tool="submit", args={})


def run_episode(
    env: BackendOpsEnv,
    task_id: str,
    seed: int,
    model_name: str,
    policy: Any,
) -> RLVRTrajectoryRecord:
    registry = get_registry()
    spec = registry.get(task_id)

    t0 = time.perf_counter()
    obs, reset_info = env.reset(seed=seed, options={"task_id": task_id})
    policy.reset(obs["prompt"])

    turns: list[TrajectoryTurn] = []
    reward = 0.0
    terminated = False
    truncated = False
    grade_report: dict[str, Any] = {}

    step_idx = 0
    while not (terminated or truncated):
        action = policy.act(obs, step_idx)
        obs, reward, terminated, truncated, info = env.step(action)
        turns.append(
            TrajectoryTurn(
                step=step_idx + 1,
                action=action,
                tool_output=ToolOutput.model_validate(obs["last_tool_output"]),
                elapsed_seconds=float(obs["elapsed_seconds"]),
            )
        )
        if "grade_report" in info:
            grade_report = info["grade_report"]
        step_idx += 1

    duration_s = round(time.perf_counter() - t0, 3)
    guardrails = grade_report.get("guardrails") or {}
    failure_mode = classify_failure_mode(grade_report, truncated)

    return RLVRTrajectoryRecord(
        episode_id=str(uuid.uuid4()),
        task_id=task_id,
        split=spec.split,
        category=spec.category,
        seed=seed,
        model=model_name,
        prompt=spec.prompt,
        trajectory=turns,
        reward=float(reward),
        passed=bool(grade_report.get("passed", False)),
        guardrail_violations=list(guardrails.get("violations", [])),
        failure_mode=failure_mode,
        num_steps=len(turns),
        duration_seconds=duration_s,
        metadata={
            "reset_timings": reset_info.get("reset_timings", {}),
            "subchecks": grade_report.get("subchecks", {}),
            "reward_mode": grade_report.get("reward_mode", "binary"),
            "error": grade_report.get("error"),
        },
    )


def summarize_rollouts(records: list[RLVRTrajectoryRecord]) -> dict[str, Any]:
    by_model_split: dict[tuple[str, str], dict[str, list[RLVRTrajectoryRecord]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for rec in records:
        by_model_split[(rec.model, rec.split)][rec.task_id].append(rec)

    summary: dict[str, Any] = {}
    for (model, split), task_map in sorted(by_model_split.items()):
        p1_vals = []
        p3_vals = []
        steps_vals = []
        for recs in task_map.values():
            n = len(recs)
            c = sum(1 for r in recs if r.passed)
            p1_vals.append(pass_at_k(n, c, 1))
            p3_vals.append(pass_at_k(n, c, min(3, n)))
            steps_vals.extend(r.num_steps for r in recs)
        summary[f"{model}:{split}"] = {
            "tasks": len(task_map),
            "episodes": sum(len(v) for v in task_map.values()),
            "pass_at_1": round(sum(p1_vals) / max(1, len(p1_vals)), 4),
            "pass_at_3": round(sum(p3_vals) / max(1, len(p3_vals)), 4),
            "avg_steps": round(sum(steps_vals) / max(1, len(steps_vals)), 2),
        }
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="BackendRLVR-Gym Multi-Turn Evaluation Harness")
    parser.add_argument("--mode", choices=["scripted", "openai"], default="scripted")
    parser.add_argument("--model", type=str, default="gpt-4o-mini")
    parser.add_argument("--api-base", type=str, default="https://api.openai.com/v1")
    parser.add_argument("--profiles", nargs="+", default=["naive-baseline", "diagnostic-heuristic", "oracle-reference"])
    parser.add_argument("--tasks", nargs="*", default=None)
    parser.add_argument("--episodes", type=int, default=3, help="Rollouts per task for Pass@k")
    parser.add_argument("--reward-mode", choices=["binary", "shaped"], default="binary")
    parser.add_argument("--output", type=str, default="eval/results/rollouts.jsonl")
    args = parser.parse_args()

    registry = get_registry()
    task_ids = args.tasks or registry.list_task_ids()
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    env = BackendOpsEnv(reward_mode=args.reward_mode)
    records: list[RLVRTrajectoryRecord] = []
    try:
        with out_path.open("w", encoding="utf-8") as fh:
            if args.mode == "scripted":
                for profile in args.profiles:
                    for tid in task_ids:
                        for attempt in range(args.episodes):
                            seed = 1000 + attempt * 17
                            policy = ScriptedBaselinePolicy(profile, tid, attempt)
                            rec = run_episode(env, tid, seed, profile, policy)
                            records.append(rec)
                            fh.write(rec.model_dump_json() + "\n")
                            fh.flush()
                            print(
                                f"[{profile}] {tid} attempt={attempt + 1}/{args.episodes} "
                                f"reward={rec.reward} passed={rec.passed} steps={rec.num_steps} "
                                f"failure={rec.failure_mode}"
                            )
            else:
                for tid in task_ids:
                    for attempt in range(args.episodes):
                        seed = 2000 + attempt * 17
                        policy = OpenAICompatiblePolicy(model=args.model, api_base=args.api_base)
                        rec = run_episode(env, tid, seed, args.model, policy)
                        records.append(rec)
                        fh.write(rec.model_dump_json() + "\n")
                        fh.flush()
    finally:
        env.close()

    summary = summarize_rollouts(records)
    print("\n=== Evaluation Summary ===")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
