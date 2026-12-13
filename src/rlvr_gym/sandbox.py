"""Docker exec sandbox wrapper for safe, bounded tool execution inside agent-sandbox."""

from __future__ import annotations

import json
import shlex
import subprocess
from pathlib import Path
from typing import Any

import docker
import httpx

from rlvr_gym.reset_manager import ALL_QUEUES, ResetConfig
from rlvr_gym.schemas import ToolOutput


def _truncate(text: str, max_chars: int) -> tuple[str, bool]:
    if len(text) <= max_chars:
        return text, False
    suffix = f"\n... [truncated {len(text) - max_chars} chars]"
    return text[: max(0, max_chars - len(suffix))] + suffix, True


class AgentSandbox:
    """Executes agent tools safely inside the isolated agent-sandbox container."""

    def __init__(
        self,
        config: ResetConfig | None = None,
        max_output_chars: int = 4000,
        default_timeout_s: int = 30,
    ) -> None:
        self.config = config or ResetConfig()
        self.max_output_chars = max_output_chars
        self.default_timeout_s = default_timeout_s
        self._docker_client = docker.from_env()
        self._http = httpx.Client(
            base_url=self.config.rabbitmq_mgmt_url,
            auth=(self.config.rabbitmq_user, self.config.rabbitmq_pass),
            timeout=5.0,
            trust_env=False,
        )

    def close(self) -> None:
        self._http.close()
        self._docker_client.close()

    def _container(self):
        return self._docker_client.containers.get(self.config.sandbox_container)

    def _resolve_worktree_path(self, rel_path: str) -> Path:
        wt_root = self.config.agent_worktree.resolve()
        candidate = (wt_root / rel_path.lstrip("/")).resolve()
        if wt_root != candidate and wt_root not in candidate.parents:
            raise ValueError(f"Path '{rel_path}' escapes the agent worktree")
        return candidate

    def run_bash(self, cmd: str, timeout: int | None = None) -> ToolOutput:
        """Execute a bash command inside agent-sandbox as non-root user with strict timeout."""
        eff_timeout = int(timeout or self.default_timeout_s)
        wrapped = f"timeout --signal=KILL {eff_timeout}s bash -lc {shlex.quote(cmd)}"
        container = self._container()
        exec_res = container.exec_run(
            ["bash", "-c", wrapped],
            user="1000:1000",
            workdir="/workspace/app",
            demux=True,
        )
        raw_out, raw_err = exec_res.output if isinstance(exec_res.output, tuple) else (exec_res.output, b"")
        stdout_raw = (raw_out or b"").decode("utf-8", errors="replace")
        stderr_raw = (raw_err or b"").decode("utf-8", errors="replace")

        stdout, out_trunc = _truncate(stdout_raw, self.max_output_chars)
        stderr, err_trunc = _truncate(stderr_raw, self.max_output_chars)
        exit_code = int(exec_res.exit_code or 0)
        if exit_code == 137 or exit_code == 124:
            stderr = (stderr + f"\nCommand timed out after {eff_timeout}s").strip()
        return ToolOutput(
            stdout=stdout,
            stderr=stderr,
            exit_code=exit_code,
            truncated=out_trunc or err_trunc,
        )

    def read_file(self, path: str, start_line: int = 1, end_line: int = 200) -> ToolOutput:
        """Read a line range from a file inside the agent worktree."""
        try:
            target = self._resolve_worktree_path(path)
        except ValueError as exc:
            return ToolOutput(stderr=str(exc), exit_code=1)

        if not target.exists():
            return ToolOutput(stderr=f"File not found: {path}", exit_code=1)
        if target.is_dir():
            entries = sorted(p.name for p in target.iterdir())
            return ToolOutput(stdout="\n".join(entries), exit_code=0)

        lines = target.read_text(encoding="utf-8", errors="replace").splitlines()
        start = max(1, int(start_line))
        end = min(len(lines), max(start, int(end_line)))
        numbered = [f"{idx}: {lines[idx - 1]}" for idx in range(start, end + 1)]
        stdout, trunc = _truncate("\n".join(numbered), self.max_output_chars)
        return ToolOutput(stdout=stdout, exit_code=0, truncated=trunc)

    def apply_patch(self, path: str, diff: str) -> ToolOutput:
        """Apply a unified diff (or full-file write if diff is not a unified diff) inside worktree."""
        try:
            target = self._resolve_worktree_path(path)
        except ValueError as exc:
            return ToolOutput(stderr=str(exc), exit_code=1)

        wt_root = self.config.agent_worktree.resolve()
        is_unified_diff = ("--- " in diff and "+++ " in diff and "@@" in diff) or diff.startswith(
            "diff --git "
        )

        if is_unified_diff:
            proc = subprocess.run(
                ["git", "apply", "--whitespace=nowarn", "-"],
                input=diff,
                cwd=str(wt_root),
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                return ToolOutput(
                    stdout=proc.stdout,
                    stderr=f"git apply failed: {proc.stderr}",
                    exit_code=proc.returncode,
                )
            return ToolOutput(stdout=f"Patch applied cleanly for {path}", exit_code=0)

        # Fallback: direct file replacement for targeted full-content edits
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(diff, encoding="utf-8")
        return ToolOutput(stdout=f"Updated {path} ({len(diff)} bytes)", exit_code=0)

    def query_db(self, sql: str) -> ToolOutput:
        """Execute read-only SQL using the app_readonly PostgreSQL role inside agent-sandbox."""
        py_script = (
            "import json, os, sys, psycopg; "
            "sql = sys.stdin.read(); "
            "dsn = os.environ['READONLY_DATABASE_URL'].replace('postgresql+psycopg://', 'postgresql://'); "
            "conn = psycopg.connect(dsn, options='-c default_transaction_read_only=on'); "
            "cur = conn.cursor(); "
            "cur.execute(sql); "
            "cols = [d.name for d in (cur.description or [])]; "
            "rows = [[str(v) if v is not None else None for v in r] for r in cur.fetchmany(200)]; "
            "print(json.dumps({'columns': cols, 'rows': rows, 'row_count': len(rows)}, indent=2)); "
            "conn.close()"
        )
        cmd = f"python -c {shlex.quote(py_script)} <<'__RLVR_SQL__'\n{sql}\n__RLVR_SQL__"
        return self.run_bash(cmd, timeout=15)

    def inspect_queues(self) -> ToolOutput:
        """Return RabbitMQ queue depths, consumer counts, and up to 5 sample messages per queue."""
        report: dict[str, Any] = {}
        try:
            for qname in ALL_QUEUES:
                q_resp = self._http.get(f"/queues/%2F/{qname}")
                if q_resp.status_code == 404:
                    report[qname] = {"exists": False, "messages": 0, "consumers": 0, "samples": []}
                    continue
                q_resp.raise_for_status()
                q_data = q_resp.json()
                peek_resp = self._http.post(
                    f"/queues/%2F/{qname}/get",
                    json={
                        "count": 5,
                        "ackmode": "ack_requeue_true",
                        "encoding": "auto",
                        "truncate": 500,
                    },
                )
                samples = []
                if peek_resp.status_code == 200:
                    for msg in peek_resp.json():
                        samples.append(
                            {
                                "routing_key": msg.get("routing_key"),
                                "payload": msg.get("payload"),
                                "headers": msg.get("properties", {}).get("headers", {}),
                            }
                        )
                report[qname] = {
                    "exists": True,
                    "messages": q_data.get("messages", 0),
                    "messages_ready": q_data.get("messages_ready", 0),
                    "messages_unacknowledged": q_data.get("messages_unacknowledged", 0),
                    "consumers": q_data.get("consumers", 0),
                    "samples": samples,
                }
        except Exception as exc:
            return ToolOutput(stderr=f"Failed to inspect RabbitMQ queues: {exc}", exit_code=1)

        stdout, trunc = _truncate(json.dumps(report, indent=2), self.max_output_chars)
        return ToolOutput(stdout=stdout, exit_code=0, truncated=trunc)

    def get_modified_files(self) -> list[str]:
        """List files currently modified or added inside the agent worktree."""
        wt = self.config.agent_worktree
        if not (wt / ".git").exists():
            return []
        proc = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=str(wt),
            capture_output=True,
            text=True,
            check=False,
        )
        files: list[str] = []
        for line in proc.stdout.splitlines():
            if len(line) >= 4:
                path_part = line[3:].strip()
                if " -> " in path_part:
                    path_part = path_part.split(" -> ", 1)[1]
                if not path_part.startswith(".pytest_cache") and "__pycache__" not in path_part:
                    files.append(path_part)
        return sorted(files)

    def extract_agent_diff(self) -> str:
        """Extract unified git diff (including newly created files) relative to task start HEAD."""
        wt = self.config.agent_worktree
        if not (wt / ".git").exists():
            return ""
        # Stage untracked files with intent-to-add (excluding caches) so git diff captures them
        untracked = subprocess.run(
            ["git", "ls-files", "--others", "--exclude-standard"],
            cwd=str(wt),
            capture_output=True,
            text=True,
            check=False,
        ).stdout.splitlines()
        to_intent_add = [
            f
            for f in untracked
            if f
            and not f.startswith(".pytest_cache")
            and "__pycache__" not in f
            and not f.endswith(".pyc")
        ]
        if to_intent_add:
            subprocess.run(
                ["git", "add", "-N", "--", *to_intent_add],
                cwd=str(wt),
                capture_output=True,
                text=True,
                check=False,
            )
        diff_proc = subprocess.run(
            ["git", "diff", "HEAD", "--", ".", ":!.pytest_cache", ":!*__pycache__*"],
            cwd=str(wt),
            capture_output=True,
            text=True,
            check=False,
        )
        return diff_proc.stdout
