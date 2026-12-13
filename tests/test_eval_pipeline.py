"""Tests for RLVR JSONL export schema validation, Pass@k math, and leaderboard chart generation."""

from __future__ import annotations

from pathlib import Path

from eval.agent_runner import classify_failure_mode, pass_at_k
from eval.export_rlvr_dataset import export_rlvr_jsonl
from eval.plot_leaderboard import generate_charts
from rlvr_gym.schemas import Action, RLVRTrajectoryRecord, ToolOutput, TrajectoryTurn


def test_pass_at_k_and_failure_classification() -> None:
    assert pass_at_k(3, 3, 1) == 1.0
    assert pass_at_k(3, 0, 3) == 0.0
    assert abs(pass_at_k(3, 1, 1) - (1 / 3)) < 1e-9
    assert pass_at_k(3, 1, 3) == 1.0

    assert classify_failure_mode({"passed": True}, False) == "none"
    assert (
        classify_failure_mode({"passed": False, "guardrails": {"passed": False}}, False)
        == "guardrail_violation"
    )
    assert (
        classify_failure_mode(
            {"passed": False, "guardrails": {"passed": True}, "subchecks": {"migration_clean": False}},
            False,
        )
        == "migration_error"
    )


def test_rlvr_export_and_plotting_pipeline(tmp_path: Path) -> None:
    raw_jsonl = tmp_path / "rollouts.jsonl"
    exported_jsonl = tmp_path / "rlvr_dataset.jsonl"
    charts_dir = tmp_path / "charts"

    sample_records = [
        RLVRTrajectoryRecord(
            episode_id="ep-1",
            task_id="T01_double_spend",
            split="train",
            category="Concurrency",
            seed=42,
            model="oracle-reference",
            prompt="Incident 101",
            trajectory=[
                TrajectoryTurn(
                    step=1,
                    action=Action(tool="query_db", args={"sql": "SELECT 1"}),
                    tool_output=ToolOutput(stdout='{"rows": [["1"]]}', exit_code=0),
                    elapsed_seconds=0.4,
                ),
                TrajectoryTurn(
                    step=2,
                    action=Action(tool="submit", args={}),
                    tool_output=ToolOutput(stdout="submitted", exit_code=0),
                    elapsed_seconds=0.8,
                ),
            ],
            reward=1.0,
            passed=True,
            failure_mode="none",
            num_steps=2,
            duration_seconds=1.2,
        ),
        RLVRTrajectoryRecord(
            episode_id="ep-2",
            task_id="T11_deadlock_batch",
            split="test",
            category="Concurrency",
            seed=42,
            model="naive-baseline",
            prompt="Incident 201",
            trajectory=[
                TrajectoryTurn(
                    step=1,
                    action=Action(tool="submit", args={}),
                    tool_output=ToolOutput(stdout="submitted", exit_code=0),
                    elapsed_seconds=0.3,
                )
            ],
            reward=0.0,
            passed=False,
            failure_mode="hidden_assertion_failed",
            num_steps=1,
            duration_seconds=0.9,
        ),
    ]

    with raw_jsonl.open("w", encoding="utf-8") as fh:
        for rec in sample_records:
            fh.write(rec.model_dump_json() + "\n")

    stats = export_rlvr_jsonl(raw_jsonl, exported_jsonl)
    assert stats["exported_records"] == 2
    assert stats["positive_records"] == 1
    assert stats["negative_records"] == 1

    # Validate every exported JSONL line parses cleanly into RLVRTrajectoryRecord
    lines = exported_jsonl.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    for line in lines:
        parsed = RLVRTrajectoryRecord.model_validate_json(line)
        assert parsed.metadata["dataset_format"] == "rlvr-grpo-v1"

    lb_png, tax_png = generate_charts(raw_jsonl, charts_dir)
    assert lb_png.exists() and lb_png.stat().st_size > 1000
    assert tax_png.exists() and tax_png.stat().st_size > 1000
