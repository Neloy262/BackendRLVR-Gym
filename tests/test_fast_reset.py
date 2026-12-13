"""Integration tests verifying <2s full-stack resets and bit-exact state isolation."""

from __future__ import annotations

import statistics

import gymnasium as gym
import psycopg
import pytest
import redis

import rlvr_gym  # noqa: F401 - triggers Gymnasium env registration
from rlvr_gym.reset_manager import FastResetManager, ResetConfig
from rlvr_gym.sandbox import AgentSandbox
from rlvr_gym.tools import TOOL_SCHEMAS, parse_action


@pytest.fixture(scope="module")
def reset_mgr() -> FastResetManager:
    mgr = FastResetManager()
    mgr.sync_base_repo()
    mgr.seed_base_template()
    yield mgr
    mgr.close()


def test_gymnasium_registration_and_tool_schemas() -> None:
    assert "rlvr_gym/BackendOps-v0" in gym.envs.registry
    tool_names = {t["function"]["name"] for t in TOOL_SCHEMAS}
    assert tool_names == {
        "run_bash",
        "read_file",
        "apply_patch",
        "query_db",
        "inspect_queues",
        "submit",
    }
    act = parse_action({"tool": "query_db", "sql": "SELECT 1"})
    assert act.tool == "query_db"
    assert act.args == {"sql": "SELECT 1"}


def test_fast_reset_median_under_two_seconds(reset_mgr: FastResetManager) -> None:
    """Run 10 consecutive full-stack resets and assert median < 2.0s."""
    # Warm up topology once
    reset_mgr.reset(task_id=None)

    durations: list[float] = []
    for _ in range(10):
        timings = reset_mgr.reset(task_id=None)
        durations.append(timings["total_s"])

    median_s = statistics.median(durations)
    print(f"\n10 consecutive reset durations (s): {durations} | median={median_s:.4f}s")
    assert median_s < 2.0, f"Median reset time {median_s:.3f}s exceeded 2.0s target"


def test_bit_exact_state_isolation_across_resets(reset_mgr: FastResetManager) -> None:
    """Mutate PG, Redis, RabbitMQ, and filesystem; verify next reset wipes all leakage."""
    cfg = ResetConfig()
    reset_mgr.reset(task_id=None)

    # 1. Dirty PostgreSQL
    with psycopg.connect(cfg.admin_dsn(cfg.active_db), autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) "
            "VALUES ('LEAK-SKU', 'Leaked Product', 999, 5)"
        )

    # 2. Dirty Redis
    r = redis.Redis.from_url(cfg.redis_url, decode_responses=True)
    r.set("price:LEAK-SKU", "999")
    assert r.get("price:LEAK-SKU") == "999"

    # 3. Dirty RabbitMQ
    reset_mgr._publish_seed_messages(
        [
            {
                "exchange": "orderflow.events",
                "routing_key": "order.created",
                "payload": {"order_id": "leak-test", "total_cents": 100},
            }
        ]
    )

    # 4. Dirty Filesystem worktree
    dirty_file = cfg.agent_worktree / "LEAKED_FILE.txt"
    dirty_file.write_text("should disappear after reset", encoding="utf-8")
    assert dirty_file.exists()

    # Reset full stack
    reset_mgr.reset(task_id=None)

    # Assert 0 leakage in PostgreSQL
    with psycopg.connect(cfg.admin_dsn(cfg.active_db)) as conn:
        row = conn.execute("SELECT COUNT(*) FROM products WHERE sku = 'LEAK-SKU'").fetchone()
        assert row is not None and row[0] == 0

    # Assert 0 leakage in Redis
    assert r.get("price:LEAK-SKU") is None
    assert r.dbsize() == 0
    r.close()

    # Assert 0 leakage in RabbitMQ
    sandbox = AgentSandbox(config=cfg)
    try:
        q_out = sandbox.inspect_queues()
        assert q_out.exit_code == 0
        assert '"messages": 0' in q_out.stdout

        # Assert 0 leakage in Filesystem
        assert not dirty_file.exists()
        assert sandbox.get_modified_files() == []

        # Verify query_db enforces read-only role
        ro_res = sandbox.query_db(
            "INSERT INTO products (sku, name, price_cents, inventory) VALUES ('X', 'X', 1, 1)"
        )
        assert ro_res.exit_code != 0

        # Verify query_db succeeds on SELECT
        sel_res = sandbox.query_db("SELECT COUNT(*) AS cnt FROM products")
        assert sel_res.exit_code == 0
        assert '"cnt"' in sel_res.stdout
    finally:
        sandbox.close()
