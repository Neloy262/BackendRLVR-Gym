"""Core Gymnasium RLVR environment for multi-service backend operations."""

from __future__ import annotations

import json
import os
import subprocess
import time
from typing import Any, Literal

import gymnasium as gym
from gymnasium import spaces

from rlvr_gym.reset_manager import FastResetManager, ResetConfig
from rlvr_gym.sandbox import AgentSandbox
from rlvr_gym.schemas import (
    Action,
    GradeReport,
    GuardrailReport,
    Observation,
    SubcheckResults,
    TaskSpec,
    ToolOutput,
)
from rlvr_gym.tools import TOOL_SCHEMAS, parse_action
from tasks.registry import TaskRegistry, get_registry


class BackendOpsEnv(gym.Env):
    """Containerized RLVR Gymnasium environment (rlvr_gym/BackendOps-v0)."""

    metadata = {"render_modes": ["ansi"]}

    def __init__(
        self,
        task_id: str | None = None,
        reward_mode: Literal["binary", "shaped"] = "binary",
        max_output_chars: int = 4000,
        command_timeout_s: int = 30,
        render_mode: str | None = "ansi",
        config: ResetConfig | None = None,
        registry: TaskRegistry | None = None,
    ) -> None:
        super().__init__()
        self.default_task_id = task_id
        self.reward_mode: Literal["binary", "shaped"] = reward_mode
        self.render_mode = render_mode
        self.config = config or ResetConfig()
        self.registry = registry or get_registry()
        self.reset_manager = FastResetManager(config=self.config, registry=self.registry)
        self.sandbox = AgentSandbox(
            config=self.config,
            max_output_chars=max_output_chars,
            default_timeout_s=command_timeout_s,
        )
        self.verifier_container = os.environ.get("RLVR_VERIFIER_CONTAINER", "rlvr-verifier")

        # Gymnasium space declarations for structured text/JSON tool interactions
        self.action_space = spaces.Text(max_length=65536)
        self.observation_space = spaces.Dict(
            {
                "prompt": spaces.Text(max_length=16384),
                "steps_remaining": spaces.Box(low=0, high=1000, shape=(), dtype=int),
                "elapsed_seconds": spaces.Box(low=0.0, high=86400.0, shape=(), dtype=float),
            }
        )

        self._current_task: TaskSpec | None = None
        self._current_seed: int = 42
        self._step_count: int = 0
        self._episode_start: float = 0.0
        self._last_obs: Observation | None = None
        self._done: bool = False

    @property
    def tool_schemas(self) -> list[dict[str, Any]]:
        return TOOL_SCHEMAS

    def _build_observation(self, tool_output: ToolOutput) -> Observation:
        assert self._current_task is not None
        elapsed = round(time.perf_counter() - self._episode_start, 3)
        remaining = max(0, self._current_task.max_steps - self._step_count)
        return Observation(
            prompt=self._current_task.prompt,
            last_tool_output=tool_output,
            steps_remaining=remaining,
            elapsed_seconds=elapsed,
            modified_files=self.sandbox.get_modified_files(),
        )

    def reset(
        self,
        *,
        seed: int | None = None,
        options: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        super().reset(seed=seed)
        opts = options or {}
        task_id = opts.get("task_id") or self.default_task_id
        if task_id is None:
            available = self.registry.list_task_ids()
            if not available:
                raise RuntimeError("No tasks registered in tasks/specs/")
            task_id = available[0]

        spec = self.registry.get(task_id)
        self._current_task = spec
        self._current_seed = int(seed if seed is not None else spec.default_seed)
        self._step_count = 0
        self._done = False

        timings = self.reset_manager.reset(task_id=task_id)
        self._episode_start = time.perf_counter()

        obs = self._build_observation(ToolOutput(stdout="", stderr="", exit_code=0))
        self._last_obs = obs
        info = {
            "task_id": task_id,
            "seed": self._current_seed,
            "split": spec.split,
            "category": spec.category,
            "reset_timings": timings,
            "tool_schemas": TOOL_SCHEMAS,
        }
        return obs.model_dump(), info

    def _invoke_out_of_band_verifier(self) -> GradeReport:
        assert self._current_task is not None
        # Stop any agent-started services so they don't compete during grading
        self.reset_manager.stop_sandbox_processes()
        agent_diff = self.sandbox.extract_agent_diff()

        payload = {
            "task_id": self._current_task.task_id,
            "seed": self._current_seed,
            "diff": agent_diff,
            "reward_mode": self.reward_mode,
            "steps": self._step_count,
            "max_steps": self._current_task.max_steps,
        }

        proc = subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                self.verifier_container,
                "python",
                "-m",
                "verifier.runner",
            ],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )

        # Parse JSON report from the last non-empty stdout line (or full stdout)
        stdout = proc.stdout.strip()
        if stdout:
            try:
                return GradeReport.model_validate_json(stdout)
            except Exception:
                # Try parsing last JSON object line in case libraries emitted logs
                for line in reversed(stdout.splitlines()):
                    line = line.strip()
                    if line.startswith("{") and line.endswith("}"):
                        try:
                            return GradeReport.model_validate_json(line)
                        except Exception:
                            pass

        return GradeReport(
            task_id=self._current_task.task_id,
            seed=self._current_seed,
            passed=False,
            reward=0.0,
            reward_mode=self.reward_mode,
            subchecks=SubcheckResults(),
            guardrails=GuardrailReport(passed=False, violations=["verifier_execution_failed"]),
            grader_output=stdout,
            error=f"Verifier exited with code {proc.returncode}: {proc.stderr.strip()}",
        )

    def _dispatch_action(self, action: Action) -> ToolOutput:
        if action.tool == "run_bash":
            return self.sandbox.run_bash(
                cmd=str(action.args["cmd"]),
                timeout=action.args.get("timeout"),
            )
        if action.tool == "read_file":
            return self.sandbox.read_file(
                path=str(action.args["path"]),
                start_line=int(action.args.get("start_line", 1)),
                end_line=int(action.args.get("end_line", 200)),
            )
        if action.tool == "apply_patch":
            return self.sandbox.apply_patch(
                path=str(action.args["path"]),
                diff=str(action.args["diff"]),
            )
        if action.tool == "query_db":
            return self.sandbox.query_db(sql=str(action.args["sql"]))
        if action.tool == "inspect_queues":
            return self.sandbox.inspect_queues()
        if action.tool == "submit":
            return ToolOutput(stdout="Submission received; invoking out-of-band verifier.", exit_code=0)
        return ToolOutput(stderr=f"Unknown tool: {action.tool}", exit_code=1)

    def step(
        self, action: Action | dict[str, Any] | str
    ) -> tuple[dict[str, Any], float, bool, bool, dict[str, Any]]:
        if self._current_task is None:
            raise RuntimeError("Call reset() before step().")
        if self._done:
            raise RuntimeError("Episode has already ended; call reset() to start a new episode.")

        try:
            parsed = parse_action(action)
        except Exception as exc:
            self._step_count += 1
            out = ToolOutput(stderr=f"Invalid action: {exc}", exit_code=1)
            obs = self._build_observation(out)
            self._last_obs = obs
            truncated = self._step_count >= self._current_task.max_steps
            info: dict[str, Any] = {"step": self._step_count}
            reward = 0.0
            if truncated:
                self._done = True
                grade = self._invoke_out_of_band_verifier()
                reward = grade.reward
                info["grade_report"] = grade.model_dump()
            return obs.model_dump(), reward, False, truncated, info

        self._step_count += 1
        tool_out = self._dispatch_action(parsed)

        terminated = parsed.tool == "submit"
        truncated = (not terminated) and (self._step_count >= self._current_task.max_steps)

        reward = 0.0
        info = {"step": self._step_count, "tool": parsed.tool}

        if terminated or truncated:
            self._done = True
            grade = self._invoke_out_of_band_verifier()
            reward = grade.reward
            info["grade_report"] = grade.model_dump()

        obs = self._build_observation(tool_out)
        self._last_obs = obs
        return obs.model_dump(), reward, terminated, truncated, info

    def render(self) -> str:
        if self._last_obs is None:
            return "<BackendOpsEnv: not reset>"
        obs = self._last_obs
        return (
            f"=== Incident ===\n{obs.prompt}\n\n"
            f"=== Status ===\n"
            f"Steps remaining: {obs.steps_remaining} | "
            f"Elapsed: {obs.elapsed_seconds:.2f}s | "
            f"Modified files: {obs.modified_files}\n\n"
            f"=== Last Tool Output (exit={obs.last_tool_output.exit_code}) ===\n"
            f"STDOUT:\n{obs.last_tool_output.stdout}\n"
            f"STDERR:\n{obs.last_tool_output.stderr}\n"
        )

    def close(self) -> None:
        self.sandbox.close()
        self.reset_manager.close()
