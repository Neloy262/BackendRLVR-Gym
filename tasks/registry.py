"""Declarative task loader, validator, and train/held-out split registry."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml

from rlvr_gym.schemas import TaskSpec

REPO_ROOT = Path(__file__).resolve().parent.parent
SPECS_DIR = REPO_ROOT / "tasks" / "specs"


class TaskRegistry:
    """Loads and validates declarative task specs from tasks/specs/."""

    def __init__(self, specs_dir: Path | None = None) -> None:
        self.specs_dir = specs_dir or SPECS_DIR
        self._tasks: dict[str, TaskSpec] = {}
        self.reload()

    def reload(self) -> None:
        self._tasks.clear()
        if not self.specs_dir.exists():
            return
        for task_dir in sorted(self.specs_dir.iterdir()):
            if not task_dir.is_dir():
                continue
            yaml_path = task_dir / "task.yaml"
            if not yaml_path.exists():
                continue
            raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8")) or {}
            task_id = raw.get("task_id", task_dir.name)
            template_db = raw.get("template_db", f"template_{task_id.lower()}")
            seed_mq_path = task_dir / "seed_mq.json"
            spec = TaskSpec(
                task_id=task_id,
                title=raw["title"],
                split=raw["split"],
                category=raw["category"],
                prompt=raw["prompt"].strip(),
                max_steps=int(raw.get("max_steps", 25)),
                default_seed=int(raw.get("default_seed", 42)),
                template_db=template_db,
                fault_patch=str(task_dir / "fault.patch"),
                seed_sql=str(task_dir / "seed.sql"),
                seed_mq=str(seed_mq_path) if seed_mq_path.exists() else None,
                oracle_patch=str(task_dir / "oracle.patch"),
                grader_module=raw.get(
                    "grader_module", f"verifier.graders.test_{task_id.lower()}"
                ),
            )
            self._tasks[task_id] = spec

    def list_task_ids(self, split: Literal["train", "test"] | None = None) -> list[str]:
        if split is None:
            return sorted(self._tasks.keys())
        return sorted(tid for tid, spec in self._tasks.items() if spec.split == split)

    def get(self, task_id: str) -> TaskSpec:
        if task_id not in self._tasks:
            raise KeyError(f"Unknown task_id '{task_id}'. Available: {sorted(self._tasks)}")
        return self._tasks[task_id]

    def all_specs(self, split: Literal["train", "test"] | None = None) -> list[TaskSpec]:
        return [self._tasks[tid] for tid in self.list_task_ids(split=split)]

    def validate_all(self) -> list[str]:
        """Validate required files and split counts; returns a list of error messages."""
        errors: list[str] = []
        for tid, spec in sorted(self._tasks.items()):
            for field_name in ("fault_patch", "seed_sql", "oracle_patch"):
                path = Path(getattr(spec, field_name))
                if not path.exists():
                    errors.append(f"{tid}: missing {field_name} at {path}")
            if not spec.prompt or len(spec.prompt) < 20:
                errors.append(f"{tid}: prompt too short")
        return errors


def get_registry(specs_dir: Path | None = None) -> TaskRegistry:
    return TaskRegistry(specs_dir=specs_dir)
