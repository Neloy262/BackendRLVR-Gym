"""Export verified (prompt, trajectory, reward, metadata) JSONL datasets for GRPO / SFT."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from rlvr_gym.schemas import RLVRTrajectoryRecord


def export_rlvr_jsonl(
    input_path: Path,
    output_path: Path,
    positive_only: bool = False,
    split: str | None = None,
) -> dict[str, Any]:
    """Validate rollout logs against RLVRTrajectoryRecord and export GRPO/SFT JSONL."""
    records: list[RLVRTrajectoryRecord] = []
    with input_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line:
                continue
            rec = RLVRTrajectoryRecord.model_validate_json(line)
            if split is not None and rec.split != split:
                continue
            if positive_only and not rec.passed:
                continue
            records.append(rec)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as out_fh:
        for rec in records:
            # Emit validated schema record with chat-style trajectory ready for GRPO/SFT trainers
            exported = rec.model_dump()
            exported["metadata"] = {
                **exported.get("metadata", {}),
                "dataset_format": "rlvr-grpo-v1",
                "verifiable_reward": True,
            }
            validated = RLVRTrajectoryRecord.model_validate(exported)
            out_fh.write(validated.model_dump_json() + "\n")

    passed_cnt = sum(1 for r in records if r.passed)
    return {
        "input_path": str(input_path),
        "output_path": str(output_path),
        "exported_records": len(records),
        "positive_records": passed_cnt,
        "negative_records": len(records) - passed_cnt,
        "mean_reward": round(sum(r.reward for r in records) / max(1, len(records)), 4),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Export verified RLVR trajectories to JSONL")
    parser.add_argument("--input", required=True, help="Input rollouts JSONL file")
    parser.add_argument("--output", required=True, help="Output RLVR dataset JSONL file")
    parser.add_argument(
        "--positive-only",
        action="store_true",
        help="Export only passed trajectories (for SFT rejection sampling)",
    )
    parser.add_argument("--split", choices=["train", "test"], default=None)
    args = parser.parse_args()

    stats = export_rlvr_jsonl(
        input_path=Path(args.input),
        output_path=Path(args.output),
        positive_only=args.positive_only,
        split=args.split,
    )
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
