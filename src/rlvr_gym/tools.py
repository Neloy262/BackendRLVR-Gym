"""OpenAI/MCP JSON-schema tool definitions and action parser for BackendRLVR-Gym."""

from __future__ import annotations

import json
from typing import Any

from rlvr_gym.schemas import Action

TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "run_bash",
            "description": (
                "Execute a shell command inside the isolated agent-sandbox container "
                "(non-root user, 30s default timeout, working directory /workspace/app)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "cmd": {
                        "type": "string",
                        "description": "Shell command to execute.",
                    },
                    "timeout": {
                        "type": "integer",
                        "description": "Optional timeout in seconds (default 30).",
                        "default": 30,
                    },
                },
                "required": ["cmd"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a line range from a file inside the /workspace/app worktree.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Relative path inside the app worktree (e.g., src/orderflow/api/orders.py).",
                    },
                    "start_line": {
                        "type": "integer",
                        "description": "1-based start line (default 1).",
                        "default": 1,
                    },
                    "end_line": {
                        "type": "integer",
                        "description": "1-based inclusive end line (default 200).",
                        "default": 200,
                    },
                },
                "required": ["path"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "apply_patch",
            "description": (
                "Apply a unified diff or full-file update to a file in the app worktree."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Relative target path inside the app worktree.",
                    },
                    "diff": {
                        "type": "string",
                        "description": "Unified diff (git apply format) or updated file content.",
                    },
                },
                "required": ["path", "diff"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_db",
            "description": (
                "Execute a read-only SQL query against PostgreSQL using the app_readonly role."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "Read-only SQL SELECT/EXPLAIN query.",
                    },
                },
                "required": ["sql"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "inspect_queues",
            "description": (
                "Inspect RabbitMQ queue depths, consumer counts, and up to 5 sample messages "
                "from the main and dead-letter queues."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "submit",
            "description": (
                "Finish the episode and trigger the out-of-band verifier container to grade "
                "your code changes and live database/queue state."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        },
    },
]


def parse_action(raw: Action | dict[str, Any] | str) -> Action:
    """Parse structured dict, OpenAI tool-call dict, JSON string, or Action model into Action."""
    if isinstance(raw, Action):
        return raw
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, dict):
        raise ValueError(f"Unsupported action type: {type(raw).__name__}")

    # Support OpenAI tool_call format: {"function": {"name": ..., "arguments": ...}}
    if "function" in raw and isinstance(raw["function"], dict):
        fn = raw["function"]
        name = fn["name"]
        args_raw = fn.get("arguments", {})
        args = json.loads(args_raw) if isinstance(args_raw, str) else (args_raw or {})
        return Action(tool=name, args=args)

    # Support flat format: {"tool": "run_bash", "args": {...}} or {"tool": "run_bash", "cmd": "..."}
    if "tool" in raw:
        tool = raw["tool"]
        if "args" in raw and isinstance(raw["args"], dict):
            args = raw["args"]
        else:
            args = {k: v for k, v in raw.items() if k != "tool"}
        return Action(tool=tool, args=args)

    if "name" in raw:
        args_raw = raw.get("arguments", raw.get("args", {}))
        args = json.loads(args_raw) if isinstance(args_raw, str) else (args_raw or {})
        return Action(tool=raw["name"], args=args)

    raise ValueError(f"Cannot parse action dictionary: {raw}")
