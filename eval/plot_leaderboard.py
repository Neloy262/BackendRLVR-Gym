"""Generate Pass@1 / Pass@3 leaderboard and failure taxonomy charts from rollout JSONL logs."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from eval.agent_runner import pass_at_k
from rlvr_gym.schemas import RLVRTrajectoryRecord


def load_rollouts_df(input_path: Path) -> pd.DataFrame:
    rows = []
    with input_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rec = RLVRTrajectoryRecord.model_validate_json(line)
            rows.append(
                {
                    "episode_id": rec.episode_id,
                    "task_id": rec.task_id,
                    "split": rec.split,
                    "category": rec.category,
                    "model": rec.model,
                    "reward": rec.reward,
                    "passed": rec.passed,
                    "failure_mode": rec.failure_mode,
                    "num_steps": rec.num_steps,
                    "duration_seconds": rec.duration_seconds,
                }
            )
    return pd.DataFrame(rows)


def generate_charts(input_path: Path, output_dir: Path) -> tuple[Path, Path]:
    df = load_rollouts_df(input_path)
    if df.empty:
        raise ValueError(f"No rollout records found in {input_path}")

    output_dir.mkdir(parents=True, exist_ok=True)

    # 1. Compute Pass@1, Pass@3, Avg Tool Calls grouped by (model, split)
    metrics_rows = []
    for (model, split), grp in df.groupby(["model", "split"], sort=True):
        p1_list = []
        p3_list = []
        for _, tgrp in grp.groupby("task_id"):
            n = len(tgrp)
            c = int(tgrp["passed"].sum())
            p1_list.append(pass_at_k(n, c, 1))
            p3_list.append(pass_at_k(n, c, min(3, n)))
        metrics_rows.append(
            {
                "model": model,
                "split": split,
                "pass_at_1": 100.0 * sum(p1_list) / max(1, len(p1_list)),
                "pass_at_3": 100.0 * sum(p3_list) / max(1, len(p3_list)),
                "avg_steps": float(grp["num_steps"].mean()),
            }
        )
    mdf = pd.DataFrame(metrics_rows)

    models = sorted(mdf["model"].unique())
    x = list(range(len(models)))
    width = 0.2

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.2), dpi=160)
    fig.patch.set_facecolor("#ffffff")

    def _val(model: str, split: str, col: str) -> float:
        sub = mdf[(mdf["model"] == model) & (mdf["split"] == split)]
        return float(sub[col].iloc[0]) if not sub.empty else 0.0

    train_p1 = [_val(m, "train", "pass_at_1") for m in models]
    train_p3 = [_val(m, "train", "pass_at_3") for m in models]
    test_p1 = [_val(m, "test", "pass_at_1") for m in models]
    test_p3 = [_val(m, "test", "pass_at_3") for m in models]

    b1 = ax1.bar([i - 1.5 * width for i in x], train_p1, width, label="Train Pass@1", color="#2563eb")
    b2 = ax1.bar([i - 0.5 * width for i in x], train_p3, width, label="Train Pass@3", color="#60a5fa")
    b3 = ax1.bar([i + 0.5 * width for i in x], test_p1, width, label="Held-Out Pass@1", color="#059669")
    b4 = ax1.bar([i + 1.5 * width for i in x], test_p3, width, label="Held-Out Pass@3", color="#34d399")

    for bars in (b1, b2, b3, b4):
        for bar in bars:
            h = bar.get_height()
            ax1.annotate(
                f"{h:.0f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.5,
            )

    ax1.set_title("BackendRLVR-Gym: Pass@1 & Pass@3 (Train vs Held-Out)", fontweight="bold")
    ax1.set_xticks(x)
    ax1.set_xticklabels(models, rotation=15, ha="right")
    ax1.set_ylabel("Pass Rate (%)")
    ax1.set_ylim(0, 118)
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.legend(frameon=False, fontsize=8.5, ncol=2)

    train_steps = [_val(m, "train", "avg_steps") for m in models]
    test_steps = [_val(m, "test", "avg_steps") for m in models]
    w2 = 0.32
    ax2.bar([i - w2 / 2 for i in x], train_steps, w2, label="Train Avg Steps", color="#7c3aed")
    ax2.bar([i + w2 / 2 for i in x], test_steps, w2, label="Held-Out Avg Steps", color="#f59e0b")
    ax2.set_title("Average Tool Calls per Episode", fontweight="bold")
    ax2.set_xticks(x)
    ax2.set_xticklabels(models, rotation=15, ha="right")
    ax2.set_ylabel("Avg Tool Calls")
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    ax2.legend(frameon=False, fontsize=9)

    plt.tight_layout()
    leaderboard_png = output_dir / "leaderboard.png"
    fig.savefig(leaderboard_png, dpi=160)
    plt.close(fig)

    # 2. Failure taxonomy stacked bar chart
    pivot = (
        df.groupby(["model", "failure_mode"])
        .size()
        .unstack(fill_value=0)
        .reindex(index=models, fill_value=0)
    )
    pct = pivot.div(pivot.sum(axis=1), axis=0) * 100.0

    palette = {
        "none": "#10b981",
        "hidden_assertion_failed": "#ef4444",
        "guardrail_violation": "#7f1d1d",
        "migration_error": "#f59e0b",
        "service_boot_failed": "#8b5cf6",
        "step_budget_exhausted": "#64748b",
    }
    ordered_modes = [m for m in palette if m in pct.columns] + [
        c for c in pct.columns if c not in palette
    ]

    fig2, ax = plt.subplots(figsize=(9.5, 5.0), dpi=160)
    fig2.patch.set_facecolor("#ffffff")
    bottom = [0.0] * len(models)
    for mode in ordered_modes:
        vals = [float(pct.loc[m, mode]) for m in models]
        label = "Passed (Verified 1.0)" if mode == "none" else mode.replace("_", " ").title()
        ax.bar(
            models,
            vals,
            bottom=bottom,
            label=label,
            color=palette.get(mode, "#94a3b8"),
            width=0.52,
        )
        bottom = [b + v for b, v in zip(bottom, vals, strict=True)]

    ax.set_title("BackendRLVR-Gym: Outcome & Failure Mode Taxonomy", fontweight="bold")
    ax.set_ylabel("Share of Episodes (%)")
    ax.set_ylim(0, 112)
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.14), ncol=3, frameon=False, fontsize=8.5)

    plt.tight_layout()
    taxonomy_png = output_dir / "failure_taxonomy.png"
    fig2.savefig(taxonomy_png, dpi=160, bbox_inches="tight")
    plt.close(fig2)

    return leaderboard_png, taxonomy_png


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot BackendRLVR-Gym leaderboard and failure taxonomy")
    parser.add_argument("--input", required=True, help="Input rollouts JSONL file")
    parser.add_argument("--output-dir", default="eval/results", help="Directory for PNG charts")
    args = parser.parse_args()

    lb_path, tax_path = generate_charts(Path(args.input), Path(args.output_dir))
    print(f"Generated:\n  - {lb_path}\n  - {tax_path}")


if __name__ == "__main__":
    main()
