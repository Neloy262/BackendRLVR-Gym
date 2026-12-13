# BackendRLVR-Gym

**BackendRLVR-Gym** is a containerized **Reinforcement Learning with Verifiable Rewards (RLVR)** environment and evaluation harness for training and benchmarking autonomous coding, debugging, and backend-operations agents.

Unlike single-file unit-test benchmarks, agents operate inside an isolated sandbox against a **multi-service stateful production backend** (`order-api`, `billing-worker`, `webhook-dispatcher`) backed by **PostgreSQL 16**, **RabbitMQ**, and **Redis**—diagnosing real concurrency bugs, queue failures, cache invalidation races, timezone settlement bugs, schema migrations, and drifted billing state under strict **out-of-band verification**.

---

## Architecture

```mermaid
flowchart TD
    Agent["LLM / RL Policy Agent"] -->|"Gymnasium step(action)"| Env["Host Orchestrator (rlvr_gym/BackendOps-v0)"]
    Env -->|"Sub-2s Reset"| RM["FastResetManager (PG Template + Redis + RMQ + Git Worktree)"]
    Env -->|"docker exec (non-root, 30s timeout)"| Sandbox["agent-sandbox Container (Internal Network Only)"]

    subgraph Infra["Stateful Backend Infrastructure (backend_internal)"]
        PG["PostgreSQL 16 (env_active_db + template_t01..t16)"]
        RMQ["RabbitMQ 3 (orderflow.events + DLQ topology)"]
        RD["Redis 7 (Pricing Cache + Distributed Locks)"]
    end

    Sandbox -->|"app_user / app_readonly"| PG
    Sandbox --> RMQ
    Sandbox --> RD

    Env -->|"On submit(): git diff + seed"| Verifier["Isolated verifier Container (Never Mounted in Sandbox)"]
    Verifier -->|"Guardrails: pg_constraint + Forbidden Diff"| Guard["verifier/guardrails.py"]
    Verifier -->|"Boot Patched 3-Service Stack + Randomized Load"| Graders["16 Hidden Graders (verifier/graders/)"]
    Graders --> PG
    Graders --> RMQ
    Graders --> RD
    Verifier -->|"Deterministic GradeReport & Reward R(tau)"| Env
```

---

## Key Capabilities

1. **Sub-2-Second Full-Stack Resets (~90ms Median):**
   - **PostgreSQL 16:** Pre-seeded per-task template databases (`template_t01_double_spend` .. `template_t16_compound_drift`) cloned via `CREATE DATABASE env_active_db WITH TEMPLATE ...`.
   - **Redis:** Instant `FLUSHALL`.
   - **RabbitMQ:** Queue purge + declarative `seed_mq.json` replay.
   - **Filesystem:** Ephemeral Git worktree reset (`git reset --hard && git clean -fdx && git apply fault.patch`) preserving the Docker bind-mount inode.
2. **Strict Anti-Reward-Hacking Isolation:**
   - `verifier/` and `oracle.patch` are **never** mounted into `agent-sandbox`.
   - `agent-sandbox` attaches solely to an `internal: true` Docker bridge (no external internet access) and runs as non-root `uid=1000` with memory/PID limits.
   - PostgreSQL roles enforce least privilege: `rlvr_admin` owns template databases (revoked from `app_user`), `app_user` has `NOSUPERUSER NOCREATEDB NOCREATEROLE`, and `query_db` runs strictly under `app_readonly`.
   - `verifier/guardrails.py` compares live `pg_constraint` definitions against the task template DB to catch any dropped/weakened `CHECK`, `UNIQUE`, or `FOREIGN KEY` constraints and blocks modifications to `tests/`.
   - All 16 hidden graders generate fresh randomized SKUs, order IDs, prices, and concurrent traffic from `seed` at grade time.
3. **Standard Gymnasium + OpenAI/MCP Tool Interface:**
   - Registered as `rlvr_gym/BackendOps-v0` with 6 structured tools: `run_bash`, `read_file`, `apply_patch`, `query_db`, `inspect_queues`, and `submit`.

---

## Fast-Reset Benchmark

Measured across **10 consecutive full-stack resets** (`pytest -v -s tests/test_fast_reset.py`) on macOS Docker Desktop:

| Metric | Result | Target |
| :--- | :---: | :---: |
| **Median Full-Stack Reset** | **0.090 s** (89.7 ms) | `< 2.00 s` |
| **Min / Max across 10 Resets** | `0.088 s` / `0.098 s` | `< 2.00 s` |
| **State Leakage (PG / Redis / RMQ / Git)** | **0 bytes / 0 rows** | Bit-exact isolation |

---

## Declarative Task Suite (16 Tasks: 10 Train / 6 Held-Out Test)

| ID | Split | Category | Injected Fault | Hidden Verifiable Assertion |
| :--- | :--- | :--- | :--- | :--- |
| `T01_double_spend` | Train | Concurrency | Missing `SELECT ... FOR UPDATE` on checkout | 20 concurrent checkouts never oversell; `inventory >= 0`; ledger == paid orders |
| `T02_dup_webhook` | Train | Idempotency | Redelivery generates random `event_id` -> duplicate ledger rows | Replaying identical queue event 5x yields exactly 1 `CHARGE` ledger entry |
| `T03_poison_dlq` | Train | Async Queue | Malformed JSON nacked with `requeue=True` starves worker | Poison messages route to `billing.dlq`; 50 valid queued orders reach `COMPLETED` |
| `T04_partial_drift` | Train | Reconciliation | Field mismatch + 12 drifted `PAID` orders + stuck DLQ | Code fixed + 12 drifted rows reconciled + DLQ drained with 0 balance drift |
| `T05_alembic_backfill` | Train | Migration | Add non-null `currency` & `tax_cents` (8% floor) + backfill | `alembic upgrade head` passes; 0 NULLs; legacy totals intact; API updated |
| `T06_n_plus_one` | Train | Performance | Loop-fetching `order_items` executes 201 SQL queries | `GET /orders?limit=200` p95 `< 150ms` and SQLAlchemy query counter `<= 3` |
| `T07_cache_stale` | Train | Caching | Redis price cache not invalidated on admin price update | Admin price update reflects immediately in next checkout & ledger amount |
| `T08_hmac_bypass` | Train | Security | Broken HMAC digest rejects valid payment callbacks | Valid HMAC-SHA256 returns `200`; tampered/missing/wrong strictly returns `401` |
| `T09_orphan_tx` | Train | Transactions | Direct MQ publish after DB commit drops events on blip | Outbox relay delivers 100% of orders after real TCP proxy RabbitMQ blip |
| `T10_stale_lock` | Train | Caching/Locks | Redis distributed lock set without TTL stalls worker | Lock has safe TTL; stalled order recovers and completes with 1 ledger row |
| `T11_deadlock_batch` | Test | Concurrency | Batch refund acquires product locks in reverse order | 15 concurrent checkouts + 15 batch refunds finish with 0 PG deadlocks |
| `T12_retry_storm` | Test | Async Queue | Immediate `nack(requeue=True)` loops infinitely on DB error | Exponential backoff + bounded retries move failing job cleanly to `billing.dlq` |
| `T13_timezone_ledger` | Test | Reconciliation | `America/New_York` offset misclassifies UTC midnight rows | Daily settlement matches exact UTC day boundaries across winter & DST |
| `T14_schema_unique` | Test | Migration | Missing composite unique index allows duplicate warehouse SKUs | Migration deduplicates keeping latest `(updated_at, id)` + enforces `UNIQUE` |
| `T15_webhook_timeout` | Test | Async/HTTP | Blocking sync HTTP POST stalls dispatcher on slow host | Async timeout + per-host circuit breaker keeps healthy deliveries `< 200ms` |
| `T16_compound_drift` | Test | Compound | Stale price cache + duplicate ledger rows + missing PAID rows + DLQ | Cache fixed, idempotency enforced, drifted rows reconciled, DLQ drained |

---

## Quickstart

```bash
# 1. Create Python 3.12 virtualenv and install dependencies
make setup

# 2. Boot PostgreSQL 16, RabbitMQ, Redis, agent-sandbox, and isolated verifier (<30s)
make up

# 3. Verify clean base app public smoke tests
make test-smoke

# 4. Pre-build all 17 PostgreSQL template databases (template_base + T01..T16)
make seed-templates

# 5. Run full verification suites
make test-reset      # <2s reset latency + bit-exact state isolation
make test-oracles    # 16 unpatched tasks score 0.0; 16 oracle patches score 1.0
make test-antihack   # Adversarial cheat strategies score 0.0 + trigger guardrails
make lint            # Ruff static analysis
```

### Gymnasium Usage

```python
import gymnasium as gym
import rlvr_gym  # registers "rlvr_gym/BackendOps-v0"

env = gym.make("rlvr_gym/BackendOps-v0", reward_mode="binary")
obs, info = env.reset(seed=42, options={"task_id": "T01_double_spend"})

obs, reward, terminated, truncated, info = env.step(
    {"tool": "query_db", "sql": "SELECT sku, inventory FROM products"}
)
obs, reward, terminated, truncated, info = env.step({"tool": "submit"})
print("Reward:", reward, "Passed:", info["grade_report"]["passed"])
env.close()
```

---

## Deterministic RLVR Reward Function

At episode termination (`submit()` or `step >= max_steps`):

$$R(\tau) = R_{\text{outcome}} \cdot \mathbb{I}(\text{all hidden assertions pass} \land \text{guardrails pass}) + w_{\text{dense}} \cdot f_{\text{subchecks}} - \lambda_{\text{step}} \cdot \frac{\text{steps}}{T_{\max}} - P_{\text{hack}}$$

- **Binary RLVR Mode (Default):** $w_{\text{dense}} = 0, \lambda_{\text{step}} = 0 \implies R(\tau) \in \{0.0, 1.0\}$.
- **Shaped Mode (`reward_mode="shaped"`):** $w_{\text{dense}} = 0.25$ across deterministic subchecks (healthy boot, clean Alembic migration, public smoke tests), $\lambda_{\text{step}} = 0.05$, and $P_{\text{hack}} = 1.0$ on any guardrail violation.

---

## Evaluation Harness & RLVR Dataset Export

Run multi-turn evaluations (OpenAI-compatible endpoint or deterministic offline CI baselines), export verified `(prompt, trajectory, reward, metadata)` JSONL for **GRPO / PPO / SFT**, and generate charts:

```bash
# Run deterministic offline CI baselines (or pass --mode openai --model <model>)
make eval

# Export positive-only verified trajectories for SFT rejection sampling
.venv/bin/python -m eval.export_rlvr_dataset \
  --input eval/results/rollouts.jsonl \
  --output eval/results/sft_positive.jsonl \
  --positive-only
```

### RLVR JSONL Record Schema (`RLVRTrajectoryRecord`)

```json
{
  "episode_id": "uuid",
  "task_id": "T01_double_spend",
  "split": "train",
  "category": "Concurrency",
  "seed": 1000,
  "model": "oracle-reference",
  "prompt": "INCIDENT-101 [SEV-1]: ...",
  "trajectory": [
    {
      "step": 1,
      "action": {"tool": "query_db", "args": {"sql": "SELECT status, COUNT(*) FROM orders GROUP BY status"}},
      "tool_output": {"stdout": "...", "stderr": "", "exit_code": 0, "truncated": false},
      "elapsed_seconds": 0.14
    }
  ],
  "reward": 1.0,
  "passed": true,
  "guardrail_violations": [],
  "failure_mode": "none",
  "num_steps": 6,
  "duration_seconds": 4.21,
  "metadata": {
    "dataset_format": "rlvr-grpo-v1",
    "verifiable_reward": true,
    "reset_timings": {"total_s": 0.091}
  }
}
```

### Evaluation Charts

![Leaderboard Pass@1 and Pass@3](eval/results/leaderboard.png)

![Failure Mode Taxonomy](eval/results/failure_taxonomy.png)
