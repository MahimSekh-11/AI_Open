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


@pytest.mark.asyncio
async def test_ai_support_rider_offline_and_offer_timeout_delays(test_env):
    client = test_env["client"]
    db = test_env["db"]
    store = test_env["store"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 12.9718, "lng": 77.5948, "speed_mps": 7.0},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "items": [{"name": "Samosa", "qty": 2, "unit_price": 40}]},
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "ai-off-1"},
        )
    ).json()
    oid = order["id"]
    raw = json.dumps(
        {"id": "pay_ai_off", "type": "payment.succeeded", "data": {"order_id": oid, "amount": order["total"]}}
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
    await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )

    # Simulate an expired dispatch offer -> DISPATCH_OFFER_TIMEOUT
    from app.models import DispatchOffer, new_id
    from app.state_machine import OfferStatus

    async with db.write_tx() as session:
        session.add(
            DispatchOffer(
                id=new_id("off"),
                order_id=oid,
                rider_id=rider["id"],
                status=OfferStatus.EXPIRED.value,
                attempt_number=1,
                distance_km=0.2,
                score=0.2,
                expires_at=utcnow() - timedelta(seconds=35),
            )
        )

    ask_timeout = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Why is it late?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert ask_timeout.status_code == 200
    assert ask_timeout.json()["delay_classification"]["code"] == "DISPATCH_OFFER_TIMEOUT"

    # Assign rider then simulate silence > 60s -> RIDER_OFFLINE
    async with db.write_tx() as session:
        await session.execute(
            update(Order).where(Order.id == oid).values(rider_id=rider["id"], assigned_at=utcnow())
        )
    await store.mark_rider_stale_for_test(rider["id"], age_seconds=75.0)

    ask_offline = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Where is my rider and why is it delayed?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert ask_offline.status_code == 200
    d_off = ask_offline.json()
    assert d_off["grounding"]["rider_online"] is False
    assert d_off["delay_classification"]["code"] == "RIDER_OFFLINE"


@pytest.mark.asyncio
async def test_ai_support_distinct_grounded_answers_per_question(test_env):
    client = test_env["client"]
    db = test_env["db"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 12.9720, "lng": 77.5950, "speed_mps": 7.5},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "items": [{"name": "Margherita Pizza", "qty": 1, "unit_price": 299}]},
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "ai-distinct-1"},
        )
    ).json()
    oid = order["id"]
    raw = json.dumps(
        {"id": "pay_ai_dist", "type": "payment.succeeded", "data": {"order_id": oid, "amount": order["total"]}}
    ).encode()
    await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", raw)},
    )
    # Mark DELIVERED with rider assigned so all milestones exist
    now = utcnow()
    async with db.write_tx() as session:
        await session.execute(
            update(Order)
            .where(Order.id == oid)
            .values(
                status="DELIVERED",
                rider_id=rider["id"],
                accepted_at=now,
                ready_at=now,
                assigned_at=now,
                picked_up_at=now,
                delivered_at=now,
            )
        )

    questions = [
        "Where is my order?",
        "Has payment succeeded?",
        "Who is my rider?",
        "What is my total and items?",
        "Show me the order timeline",
        "Why is it late?",
    ]
    answers = []
    for q in questions:
        r = await client.post(
            "/api/support/ask",
            json={"order_id": oid, "question": q},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        assert r.status_code == 200
        ans = r.json()["answer"]
        assert "DELIVERED" in ans
        answers.append(ans)

    # Every single question MUST receive a distinct, intent-specific grounded answer!
    assert len(set(answers)) == len(questions), f"Got duplicate answers: {answers}"
    assert "PAID" in answers[1] and "pay_ai_dist" in answers[1]
    assert rider["id"] in answers[2]
    assert "Margherita Pizza" in answers[3] and f"{order['total']:.2f}" in answers[3]
    assert "PLACED @" in answers[4] and "DELIVERED @" in answers[4]
    assert "ON_TIME" in answers[5]
