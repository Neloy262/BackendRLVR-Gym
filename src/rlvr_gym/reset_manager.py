"""Sub-2-second full-stack reset manager (PostgreSQL templates, Redis, RabbitMQ, Git worktree)."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

import aio_pika
import httpx
import psycopg
import redis

from tasks.registry import REPO_ROOT, TaskRegistry, get_registry

logger = logging.getLogger(__name__)

ALL_QUEUES = ("billing.orders", "billing.dlq", "webhook.dispatch", "webhook.dlq")


class ResetConfig:
    """Host-side connection endpoints for the fast reset engine."""

    def __init__(self) -> None:
        self.repo_root = Path(os.environ.get("RLVR_REPO_ROOT", str(REPO_ROOT)))
        self.app_source_dir = self.repo_root / "app"
        self.worktrees_root = self.repo_root / ".worktrees"
        self.base_git_repo = self.worktrees_root / "base_app_repo"
        self.agent_worktree = self.worktrees_root / "agent_app"

        self.pg_host = os.environ.get("RLVR_PG_HOST", "127.0.0.1")
        self.pg_port = int(os.environ.get("RLVR_PG_PORT", "5433"))
        self.pg_admin_user = os.environ.get("RLVR_PG_ADMIN_USER", "rlvr_admin")
        self.pg_admin_pass = os.environ.get("RLVR_PG_ADMIN_PASS", "rlvr_admin_secret")
        self.active_db = os.environ.get("RLVR_ACTIVE_DB", "env_active_db")

        self.redis_url = os.environ.get("RLVR_REDIS_URL", "redis://127.0.0.1:6380/0")
        self.rabbitmq_url = os.environ.get(
            "RLVR_RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5673/"
        )
        self.rabbitmq_mgmt_url = os.environ.get(
            "RLVR_RABBITMQ_MGMT_URL", "http://127.0.0.1:15673/api"
        )
        self.rabbitmq_user = os.environ.get("RLVR_RABBITMQ_USER", "guest")
        self.rabbitmq_pass = os.environ.get("RLVR_RABBITMQ_PASS", "guest")
        self.sandbox_container = os.environ.get("RLVR_SANDBOX_CONTAINER", "rlvr-agent-sandbox")

    def admin_dsn(self, dbname: str = "postgres") -> str:
        return (
            f"postgresql://{self.pg_admin_user}:{self.pg_admin_pass}"
            f"@{self.pg_host}:{self.pg_port}/{dbname}"
        )

    def app_sync_dsn(self, dbname: str) -> str:
        return f"postgresql+psycopg://app_user:app_pass@{self.pg_host}:{self.pg_port}/{dbname}"


class FastResetManager:
    """Orchestrates <2s deterministic resets across Postgres, Redis, RabbitMQ, and Git worktree."""

    def __init__(
        self,
        config: ResetConfig | None = None,
        registry: TaskRegistry | None = None,
    ) -> None:
        self.config = config or ResetConfig()
        self.registry = registry or get_registry()
        self._redis = redis.Redis.from_url(self.config.redis_url, decode_responses=True)
        self._http = httpx.Client(
            base_url=self.config.rabbitmq_mgmt_url,
            auth=(self.config.rabbitmq_user, self.config.rabbitmq_pass),
            timeout=5.0,
            trust_env=False,
        )
        self._topology_initialized = False
        self._base_commit_sha: str | None = None

    def close(self) -> None:
        self._http.close()
        self._redis.close()

    # ------------------------------------------------------------------
    # Git worktree management
    # ------------------------------------------------------------------
    def _run_git(self, cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["git", *args],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            check=check,
        )

    def sync_base_repo(self) -> str:
        """Build/refresh the clean base git repository from app/ and attach agent worktree."""
        self.config.worktrees_root.mkdir(parents=True, exist_ok=True)
        base_repo = self.config.base_git_repo
        worktree = self.config.agent_worktree

        if not (base_repo / ".git").exists():
            base_repo.mkdir(parents=True, exist_ok=True)
            self._run_git(base_repo, "init", "-b", "main")
            self._run_git(base_repo, "config", "user.name", "rlvr-reset")
            self._run_git(base_repo, "config", "user.email", "rlvr@local")

        # Sync clean files from app/ into base_repo (excluding caches)
        ignore_names = {"__pycache__", ".pytest_cache", ".ruff_cache", ".git"}
        for existing in list(base_repo.iterdir()):
            if existing.name == ".git":
                continue
            if existing.is_dir():
                shutil.rmtree(existing)
            else:
                existing.unlink()

        for src_item in self.config.app_source_dir.iterdir():
            if src_item.name in ignore_names:
                continue
            dst_item = base_repo / src_item.name
            if src_item.is_dir():
                shutil.copytree(
                    src_item,
                    dst_item,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
                )
            else:
                shutil.copy2(src_item, dst_item)

        self._run_git(base_repo, "add", "-A")
        status = self._run_git(base_repo, "status", "--porcelain").stdout.strip()
        if status or self._run_git(base_repo, "rev-parse", "--verify", "HEAD", check=False).returncode != 0:
            self._run_git(base_repo, "commit", "--allow-empty", "-m", "base-app-snapshot")

        sha = self._run_git(base_repo, "rev-parse", "HEAD").stdout.strip()
        self._base_commit_sha = sha

        # Attach ephemeral git worktree WITHOUT deleting the worktree mount root inode
        git_marker = worktree / ".git"
        if not git_marker.exists():
            # Preserve existing mounted directory inode by initializing worktree into a temp dir
            # and moving its contents into the mounted directory, then repairing git worktree path.
            worktree.mkdir(parents=True, exist_ok=True)
            # Clear current contents of agent_app mount dir without unlinking the dir itself
            for child in list(worktree.iterdir()):
                if child.is_dir():
                    shutil.rmtree(child)
                else:
                    child.unlink()
            tmp_wt = self.config.worktrees_root / "_tmp_wt"
            if tmp_wt.exists():
                shutil.rmtree(tmp_wt)
            self._run_git(base_repo, "worktree", "prune")
            self._run_git(base_repo, "worktree", "add", "--detach", str(tmp_wt), sha)
            for child in list(tmp_wt.iterdir()):
                shutil.move(str(child), str(worktree / child.name))
            tmp_wt.rmdir()
            # Update worktree pointer to agent_app
            wt_gitdir = base_repo / ".git" / "worktrees" / "_tmp_wt"
            if wt_gitdir.exists():
                (wt_gitdir / "gitdir").write_text(f"{worktree / '.git'}\n", encoding="utf-8")
            self._run_git(base_repo, "worktree", "repair", str(worktree))

        return sha

    def reset_worktree(self, fault_patch: str | Path | None = None) -> float:
        """Reset the ephemeral git worktree to clean base HEAD and apply fault.patch."""
        t0 = time.perf_counter()
        if self._base_commit_sha is None or not (self.config.agent_worktree / ".git").exists():
            self.sync_base_repo()

        wt = self.config.agent_worktree
        assert self._base_commit_sha is not None

        self._run_git(wt, "checkout", "--detach", "--force", self._base_commit_sha)
        self._run_git(wt, "reset", "--hard", self._base_commit_sha)
        self._run_git(wt, "clean", "-fdx")

        if fault_patch is not None:
            patch_path = Path(fault_patch)
            if patch_path.exists() and patch_path.read_text(encoding="utf-8").strip():
                self._run_git(wt, "apply", "--whitespace=nowarn", str(patch_path))
                self._run_git(wt, "add", "-A")
                self._run_git(
                    wt,
                    "-c",
                    "user.name=rlvr-reset",
                    "-c",
                    "user.email=rlvr@local",
                    "commit",
                    "--allow-empty",
                    "-m",
                    "task-fault-baseline",
                )

        return time.perf_counter() - t0

    # ------------------------------------------------------------------
    # PostgreSQL template databases & instant clone
    # ------------------------------------------------------------------
    def _terminate_db_connections(self, conn: psycopg.Connection, dbname: str) -> None:
        conn.execute(
            """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = %s AND pid <> pg_backend_pid()
            """,
            (dbname,),
        )

    def _grant_readonly_on_db(self, dbname: str) -> None:
        with psycopg.connect(self.config.admin_dsn(dbname), autocommit=True) as conn:
            conn.execute("GRANT USAGE ON SCHEMA public TO app_user, app_readonly;")
            conn.execute("GRANT CREATE ON SCHEMA public TO app_user;")
            conn.execute("GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO app_user;")
            conn.execute("GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO app_user;")
            conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO app_readonly;")
            conn.execute("GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO app_readonly;")
            # Ensure app_user owns all tables/sequences in public so Alembic migrations work
            rows = conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            ).fetchall()
            for (tbl,) in rows:
                conn.execute(f'ALTER TABLE public."{tbl}" OWNER TO app_user;')
            seq_rows = conn.execute(
                "SELECT sequencename FROM pg_sequences WHERE schemaname = 'public'"
            ).fetchall()
            for (seq,) in seq_rows:
                conn.execute(f'ALTER SEQUENCE public."{seq}" OWNER TO app_user;')

    def seed_base_template(self) -> None:
        """Create template_base (owned by rlvr_admin) with Alembic 0001_initial_schema applied."""
        with psycopg.connect(self.config.admin_dsn("postgres"), autocommit=True) as conn:
            self._terminate_db_connections(conn, "template_base")
            conn.execute("DROP DATABASE IF EXISTS template_base;")
            conn.execute("CREATE DATABASE template_base OWNER app_user;")
            conn.execute("GRANT CONNECT ON DATABASE template_base TO app_readonly;")

        # Run Alembic upgrade head against template_base
        env = os.environ.copy()
        env["SYNC_DATABASE_URL"] = self.config.app_sync_dsn("template_base")
        env["PYTHONPATH"] = str(self.config.app_source_dir / "src")
        alembic_bin = self.config.repo_root / ".venv" / "bin" / "alembic"
        cmd = [str(alembic_bin) if alembic_bin.exists() else "alembic", "upgrade", "head"]
        subprocess.run(
            cmd,
            cwd=str(self.config.app_source_dir),
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )
        self._grant_readonly_on_db("template_base")
        with psycopg.connect(self.config.admin_dsn("postgres"), autocommit=True) as conn:
            self._terminate_db_connections(conn, "template_base")
            conn.execute("ALTER DATABASE template_base OWNER TO rlvr_admin;")
            conn.execute("REVOKE CONNECT ON DATABASE template_base FROM PUBLIC, app_user, app_readonly;")

    def seed_task_template(self, task_id: str) -> str:
        """Build template_<task_id> (owned by rlvr_admin, locked from app_user) from template_base + seed.sql."""
        spec = self.registry.get(task_id)
        template_db = spec.template_db
        with psycopg.connect(self.config.admin_dsn("postgres"), autocommit=True) as conn:
            self._terminate_db_connections(conn, template_db)
            conn.execute(f'DROP DATABASE IF EXISTS "{template_db}";')
            conn.execute(
                f'CREATE DATABASE "{template_db}" WITH TEMPLATE template_base OWNER rlvr_admin;'
            )

        seed_sql_path = Path(spec.seed_sql)
        if seed_sql_path.exists():
            sql_text = seed_sql_path.read_text(encoding="utf-8").strip()
            if sql_text:
                with psycopg.connect(self.config.admin_dsn(template_db), autocommit=True) as conn:
                    conn.execute(sql_text)
        self._grant_readonly_on_db(template_db)
        with psycopg.connect(self.config.admin_dsn("postgres"), autocommit=True) as conn:
            self._terminate_db_connections(conn, template_db)
            conn.execute(f'REVOKE CONNECT ON DATABASE "{template_db}" FROM PUBLIC, app_user, app_readonly;')
        return template_db

    def seed_all_templates(self, task_ids: list[str] | None = None) -> list[str]:
        """Pre-create template_base and one PostgreSQL template database per task."""
        self.sync_base_repo()
        self.seed_base_template()
        self.registry.reload()
        targets = task_ids or self.registry.list_task_ids()
        created = ["template_base"]
        for tid in targets:
            tpl = self.seed_task_template(tid)
            created.append(tpl)
            logger.info("Seeded PostgreSQL template %s", tpl)
        return created

    def reset_postgres(self, template_db: str) -> float:
        t0 = time.perf_counter()
        active_db = self.config.active_db
        with psycopg.connect(self.config.admin_dsn("postgres"), autocommit=True) as conn:
            self._terminate_db_connections(conn, active_db)
            conn.execute(f'DROP DATABASE IF EXISTS "{active_db}";')
            conn.execute(
                f'CREATE DATABASE "{active_db}" WITH TEMPLATE "{template_db}" OWNER app_user;'
            )
            conn.execute(f'GRANT CONNECT ON DATABASE "{active_db}" TO app_user, app_readonly;')
        return time.perf_counter() - t0

    # ------------------------------------------------------------------
    # Redis flush
    # ------------------------------------------------------------------
    def reset_redis(self) -> float:
        t0 = time.perf_counter()
        self._redis.flushall()
        return time.perf_counter() - t0

    # ------------------------------------------------------------------
    # RabbitMQ purge & fixture seed
    # ------------------------------------------------------------------
    async def _ensure_topology_async(self) -> None:
        from orderflow.mq import declare_topology

        connection = await aio_pika.connect_robust(self.config.rabbitmq_url, timeout=5.0)
        try:
            channel = await connection.channel()
            await declare_topology(channel)
        finally:
            await connection.close()

    def ensure_mq_topology(self) -> None:
        if not self._topology_initialized:
            asyncio.run(self._ensure_topology_async())
            self._topology_initialized = True

    def reset_rabbitmq(self, seed_mq_path: str | Path | None = None) -> float:
        t0 = time.perf_counter()
        self.ensure_mq_topology()

        for qname in ALL_QUEUES:
            resp = self._http.delete(f"/queues/%2F/{qname}/contents")
            if resp.status_code == 404:
                self._topology_initialized = False
                self.ensure_mq_topology()
                self._http.delete(f"/queues/%2F/{qname}/contents")

        if seed_mq_path is not None:
            path = Path(seed_mq_path)
            if path.exists():
                entries: list[dict[str, Any]] = json.loads(path.read_text(encoding="utf-8"))
                if entries:
                    self._publish_seed_messages(entries)

        return time.perf_counter() - t0

    def _publish_seed_messages(self, entries: list[dict[str, Any]]) -> None:
        for entry in entries:
            exchange = entry.get("exchange", "orderflow.events")
            routing_key = entry["routing_key"]
            payload = entry["payload"]
            raw_body = payload if isinstance(payload, str) else json.dumps(payload)
            headers = entry.get("headers", {})
            body = {
                "properties": {
                    "delivery_mode": 2,
                    "content_type": "application/json",
                    "headers": headers,
                },
                "routing_key": routing_key,
                "payload": raw_body,
                "payload_encoding": "string",
            }
            resp = self._http.post(f"/exchanges/%2F/{exchange}/publish", json=body)
            resp.raise_for_status()

    # ------------------------------------------------------------------
    # Stop stray sandbox background processes before reset
    # ------------------------------------------------------------------
    def stop_sandbox_processes(self) -> None:
        """Terminate any background uvicorn/worker processes inside agent-sandbox."""
        subprocess.run(
            [
                "docker",
                "exec",
                self.config.sandbox_container,
                "bash",
                "-c",
                "pkill -f 'uvicorn|billing_worker|webhook_dispatcher' || true",
            ],
            capture_output=True,
            text=True,
            check=False,
        )

    # ------------------------------------------------------------------
    # Full-stack <2s reset
    # ------------------------------------------------------------------
    def reset(self, task_id: str | None = None, stop_sandbox: bool = True) -> dict[str, float]:
        """Perform a full-stack reset for a task (or template_base if task_id is None)."""
        total_start = time.perf_counter()

        if stop_sandbox:
            self.stop_sandbox_processes()

        if task_id is None:
            template_db = "template_base"
            fault_patch = None
            seed_mq = None
        else:
            spec = self.registry.get(task_id)
            template_db = spec.template_db
            fault_patch = spec.fault_patch
            seed_mq = spec.seed_mq

        pg_s = self.reset_postgres(template_db)
        redis_s = self.reset_redis()
        mq_s = self.reset_rabbitmq(seed_mq)
        wt_s = self.reset_worktree(fault_patch)
        total_s = time.perf_counter() - total_start

        return {
            "postgres_s": round(pg_s, 4),
            "redis_s": round(redis_s, 4),
            "rabbitmq_s": round(mq_s, 4),
            "worktree_s": round(wt_s, 4),
            "total_s": round(total_s, 4),
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="BackendRLVR-Gym Fast Reset Manager")
    parser.add_argument(
        "--seed-templates",
        action="store_true",
        help="Build PostgreSQL template databases for base and all registered tasks",
    )
    parser.add_argument(
        "--reset",
        type=str,
        default=None,
        help="Reset active environment to the given task_id (or 'base')",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    mgr = FastResetManager()
    try:
        if args.seed_templates:
            created = mgr.seed_all_templates()
            print(f"Seeded {len(created)} template database(s): {', '.join(created)}")
        if args.reset:
            tid = None if args.reset == "base" else args.reset
            timings = mgr.reset(task_id=tid)
            print(json.dumps(timings, indent=2))
    finally:
        mgr.close()


if __name__ == "__main__":
    main()
