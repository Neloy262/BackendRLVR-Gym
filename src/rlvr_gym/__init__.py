"""BackendRLVR-Gym: Gymnasium registration and public exports."""

from __future__ import annotations

from rlvr_gym.schemas import (
    Action,
    GradeReport,
    GuardrailReport,
    Observation,
    RLVRTrajectoryRecord,
    StepResult,
    SubcheckResults,
    TaskSpec,
    ToolOutput,
)
from rlvr_gym.tools import TOOL_SCHEMAS, parse_action

ENV_ID = "rlvr_gym/BackendOps-v0"

try:
    import gymnasium as gym

    from rlvr_gym.env import BackendOpsEnv
    from rlvr_gym.reset_manager import FastResetManager, ResetConfig

    if ENV_ID not in gym.envs.registry:
        gym.register(
            id=ENV_ID,
            entry_point="rlvr_gym.env:BackendOpsEnv",
        )
except ImportError:  # Lightweight verifier container only imports rlvr_gym.schemas
    BackendOpsEnv = None  # type: ignore[assignment,misc]
    FastResetManager = None  # type: ignore[assignment,misc]
    ResetConfig = None  # type: ignore[assignment,misc]

__all__ = [
    "ENV_ID",
    "Action",
    "BackendOpsEnv",
    "FastResetManager",
    "GradeReport",
    "GuardrailReport",
    "Observation",
    "RLVRTrajectoryRecord",
    "ResetConfig",
    "StepResult",
    "SubcheckResults",
    "TOOL_SCHEMAS",
    "TaskSpec",
    "ToolOutput",
    "parse_action",
]
