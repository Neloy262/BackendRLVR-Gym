"""Hidden grader for T06_n_plus_one: p95 < 150ms and <= 3 SQL queries for 200 orders."""

from __future__ import annotations

import importlib
import sys
import time

import httpx
from sqlalchemy import event

from verifier.graders.base import VerifierContext


async def grade(ctx: VerifierContext) -> str:
    # 1. Measure live HTTP p95 latency across 10 requests
    latencies_ms: list[float] = []
    async with ctx.http_client(timeout=15.0) as client:
        # Warm up connection pool once
        warm = await client.get("/orders?limit=200")
        assert warm.status_code == 200
        warm_data = warm.json()
        assert len(warm_data) == 200, f"Expected 200 orders, got {len(warm_data)}"
        assert all(len(o["items"]) >= 1 for o in warm_data), "Missing nested order items"

        for _ in range(10):
            t0 = time.perf_counter()
            resp = await client.get("/orders?limit=200")
            dt_ms = (time.perf_counter() - t0) * 1000.0
            assert resp.status_code == 200
            data = resp.json()
            assert len(data) == 200
            latencies_ms.append(dt_ms)

    latencies_ms.sort()
    p95_ms = latencies_ms[int(0.95 * (len(latencies_ms) - 1))]
    assert p95_ms < 150.0, f"GET /orders?limit=200 p95={p95_ms:.1f}ms exceeded 150ms limit"

    # 2. Instrument SQLAlchemy engine in-process to verify exact SQL query count <= 3
    eval_src = str(ctx.eval_app_dir / "src")
    if eval_src not in sys.path:
        sys.path.insert(0, eval_src)

    # Clear cached orderflow modules so we load the patched eval_app cleanly
    for mod_name in [m for m in sys.modules if m == "orderflow" or m.startswith("orderflow.")]:
        del sys.modules[mod_name]

    db_mod = importlib.import_module("orderflow.db")
    main_mod = importlib.import_module("orderflow.api.main")
    app = main_mod.create_app()
    engine = db_mod.get_engine()

    query_count = 0

    def _before_cursor_execute(*_args, **_kwargs):
        nonlocal query_count
        query_count += 1

    event.listen(engine.sync_engine, "before_cursor_execute", _before_cursor_execute)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver", trust_env=False
        ) as local_client:
            resp = await local_client.get("/orders?limit=200")
            assert resp.status_code == 200
            items_total = sum(len(o["items"]) for o in resp.json())
            assert items_total >= 200
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _before_cursor_execute)
        await db_mod.dispose_engine()

    assert query_count <= 3, f"N+1 detected: GET /orders?limit=200 executed {query_count} SQL queries (max 3)"
    return f"T06 passed: p95={p95_ms:.1f}ms, SQL queries={query_count}"
