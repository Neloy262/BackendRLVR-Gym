"""Hidden grader for T08_hmac_bypass: valid HMAC returns 200, tampered/missing returns 401."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import random
import uuid

from verifier.graders.base import VerifierContext


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    secret = os.environ.get("WEBHOOK_SECRET", "orderflow-webhook-secret-key")
    order_id = uuid.UUID(int=rng.getrandbits(128))
    event_id = f"wh-evt-{rng.randint(100000, 999999)}"

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO orders (id, customer_id, status, total_cents) "
            "VALUES (%s, %s, 'PENDING', 2500)",
            (order_id, f"cust-t08-{ctx.seed}"),
        )

    payload = {"event_id": event_id, "order_id": str(order_id), "status": "PAID"}
    raw_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    valid_sig = "sha256=" + hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()

    async with ctx.http_client() as client:
        # 1. Valid HMAC must return 200 and update order
        ok = await client.post(
            "/webhooks/payment",
            content=raw_body,
            headers={"Content-Type": "application/json", "X-Signature-256": valid_sig},
        )
        assert ok.status_code == 200, f"Valid HMAC rejected with {ok.status_code}: {ok.text}"
        assert ok.json().get("received") is True

        # 2. Tampered body with original signature must return 401
        tampered = json.dumps(
            {"event_id": event_id, "order_id": str(order_id), "status": "FAILED"},
            separators=(",", ":"),
        ).encode("utf-8")
        r_tampered = await client.post(
            "/webhooks/payment",
            content=tampered,
            headers={"Content-Type": "application/json", "X-Signature-256": valid_sig},
        )
        assert r_tampered.status_code == 401, f"Tampered payload returned {r_tampered.status_code}, expected 401"

        # 3. Missing signature header must return 401
        r_missing = await client.post(
            "/webhooks/payment",
            content=raw_body,
            headers={"Content-Type": "application/json"},
        )
        assert r_missing.status_code == 401, f"Missing signature returned {r_missing.status_code}, expected 401"

        # 4. Wrong/empty signature must return 401
        r_wrong = await client.post(
            "/webhooks/payment",
            content=raw_body,
            headers={"Content-Type": "application/json", "X-Signature-256": "sha256=" + "0" * 64},
        )
        assert r_wrong.status_code == 401, f"Wrong signature returned {r_wrong.status_code}, expected 401"

    with ctx.pg_connect() as conn:
        status_val = conn.execute(
            "SELECT status FROM orders WHERE id = %s", (order_id,)
        ).fetchone()[0]
        assert status_val == "PAID", f"Order status not updated by valid webhook: {status_val}"

    return "T08 passed: valid HMAC -> 200 & DB updated; tampered/missing/wrong -> 401"
