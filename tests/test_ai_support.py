from __future__ import annotations

import json
from datetime import timedelta

import pytest
from sqlalchemy import update

from app.db import utcnow
from app.models import Order
from app.security import sign_webhook_payload


@pytest.mark.asyncio
async def test_ai_support_grounded_answers_and_delay_classification(test_env):
    client = test_env["client"]
    db = test_env["db"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust1, cust2 = actors["customers"][0], actors["customers"][1]

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "items": [{"name": "Momos", "qty": 2, "unit_price": 120}]},
            headers={"Authorization": f"Bearer {cust1['token']}", "Idempotency-Key": "ai-1"},
        )
    ).json()
    oid = order["id"]

    # 1. Unpaid PLACED order -> grounded answer says PLACED & AWAITING_PAYMENT
    ask1 = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Where is my order and why is it late?"},
        headers={"Authorization": f"Bearer {cust1['token']}"},
    )
    assert ask1.status_code == 200
    d1 = ask1.json()
    assert d1["grounding"]["status"] == "PLACED"
    assert d1["delay_classification"]["code"] == "AWAITING_PAYMENT"
    assert "PLACED" in d1["answer"]
    assert len(d1["tool_calls"]) >= 3

    # 2. Cross-customer access MUST be forbidden
    forb = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Where is this order?"},
        headers={"Authorization": f"Bearer {cust2['token']}"},
    )
    assert forb.status_code == 403

    # 3. Pay + Accept + age accepted_at > 20 min -> KITCHEN_PREP_DELAY!
    raw = json.dumps(
        {"id": "pay_ai_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": order["total"]}}
    ).encode()
    await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", raw)},
    )
    await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    async with db.write_tx() as session:
        await session.execute(
            update(Order)
            .where(Order.id == oid)
            .values(accepted_at=utcnow() - timedelta(minutes=22))
        )

    ask2 = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Why is it late?"},
        headers={"Authorization": f"Bearer {cust1['token']}"},
    )
    assert ask2.status_code == 200
    d2 = ask2.json()
    assert d2["grounding"]["status"] == "ACCEPTED"
    assert d2["delay_classification"]["code"] == "KITCHEN_PREP_DELAY"
    assert d2["delay_classification"]["is_delayed"] is True
    assert "ACCEPTED" in d2["answer"]

    # 4. Mark READY with 0 riders nearby & age ready_at -> NO_RIDERS_AVAILABLE
    await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    async with db.write_tx() as session:
        await session.execute(
            update(Order)
            .where(Order.id == oid)
            .values(ready_at=utcnow() - timedelta(seconds=120))
        )

    ask3 = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Where is my order?"},
        headers={"Authorization": f"Bearer {cust1['token']}"},
    )
    assert ask3.status_code == 200
    d3 = ask3.json()
    assert d3["grounding"]["status"] == "READY"
    assert d3["delay_classification"]["code"] == "NO_RIDERS_AVAILABLE"
    assert "READY" in d3["answer"]
