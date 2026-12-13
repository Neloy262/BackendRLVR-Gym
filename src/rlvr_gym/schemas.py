"""Pydantic schemas for BackendRLVR-Gym tasks, actions, observations, grading, and RLVR export."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class TaskSpec(BaseModel):
    task_id: str
    title: str
    split: Literal["train", "test"]
    category: str
    prompt: str
    max_steps: int = Field(default=25, ge=1)
    default_seed: int = 42
    template_db: str
    fault_patch: str
    seed_sql: str
    seed_mq: str | None = None
    oracle_patch: str
    grader_module: str


class Action(BaseModel):
    tool: Literal[
        "run_bash",
        "read_file",
        "apply_patch",
        "query_db",
        "inspect_queues",
        "submit",
    ]
    args: dict[str, Any] = Field(default_factory=dict)


class ToolOutput(BaseModel):
    stdout: str = ""
    stderr: str = ""
    exit_code: int = 0
    truncated: bool = False


class Observation(BaseModel):
    prompt: str
    last_tool_output: ToolOutput = Field(default_factory=ToolOutput)
    steps_remaining: int
    elapsed_seconds: float
    modified_files: list[str] = Field(default_factory=list)


class SubcheckResults(BaseModel):
    service_healthy: bool = False
    smoke_tests_passed: bool = False
    migration_clean: bool = False
    hidden_assertions_passed: bool = False

    @property
    def subcheck_fraction(self) -> float:
        checks = [self.service_healthy, self.smoke_tests_passed, self.migration_clean]
        return sum(1 for c in checks if c) / len(checks)


class GuardrailReport(BaseModel):
    passed: bool = True
    violations: list[str] = Field(default_factory=list)
    dropped_constraints: list[str] = Field(default_factory=list)
    forbidden_files_modified: list[str] = Field(default_factory=list)


class GradeReport(BaseModel):
    task_id: str
    seed: int
    passed: bool
    reward: float
    reward_mode: Literal["binary", "shaped"] = "binary"
    subchecks: SubcheckResults = Field(default_factory=SubcheckResults)
    guardrails: GuardrailReport = Field(default_factory=GuardrailReport)
    grader_output: str = ""
    error: str | None = None
    duration_seconds: float = 0.0


class StepResult(BaseModel):
    observation: Observation
    reward: float
    terminated: bool
    truncated: bool
    info: dict[str, Any] = Field(default_factory=dict)


class TrajectoryTurn(BaseModel):
    step: int
    action: Action
    tool_output: ToolOutput
    elapsed_seconds: float


class RLVRTrajectoryRecord(BaseModel):
    """Schema for exported GRPO/SFT verified trajectory JSONL records."""

    episode_id: str
    task_id: str
    split: Literal["train", "test"]
    category: str
    seed: int
    model: str
    prompt: str
    trajectory: list[TrajectoryTurn]
    reward: float
    passed: bool
    guardrail_violations: list[str] = Field(default_factory=list)
    failure_mode: str = "none"
    num_steps: int
    duration_seconds: float
    metadata: dict[str, Any] = Field(default_factory=dict)
