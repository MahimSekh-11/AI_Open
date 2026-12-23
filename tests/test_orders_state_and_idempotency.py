from __future__ import annotations

import asyncio
import json

import pytest

from app.security import sign_webhook_payload


async def _pay_order(client, order_id: str, total: float, event_id: str):
    raw = json.dumps(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        }
    ).encode("utf-8")
    sig = sign_webhook_payload("whsec_aiopen_r2_test", raw)
    return await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )


@pytest.mark.asyncio
async def test_idempotent_order_creation_sequential_and_parallel(test_env):
    client = test_env["client"]
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    body = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Biryani", "quantity": 2, "price": 180}],
    }
    headers = {"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "idem-race-key-1"}

    # Fire 10 simultaneous identical requests
    responses = await asyncio.gather(
        *[client.post("/api/orders", json=body, headers=headers) for _ in range(10)]
    )
    order_ids = {r.json()["id"] for r in responses}
    assert len(order_ids) == 1
    assert all(r.status_code in (200, 201) for r in responses)
    order = responses[0].json()
    assert {"id", "status", "total"}.issubset(order.keys())
    assert order["status"] == "PLACED"
    assert order["total"] == order["subtotal"] + order["delivery_fee"]

    # Reuse same key with DIFFERENT payload -> 409 Conflict
    diff_body = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Dosa", "quantity": 1, "price": 90}],
    }
    conflict = await client.post("/api/orders", json=diff_body, headers=headers)
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


@pytest.mark.asyncio
async def test_strict_state_machine_and_payment_gate(test_env):
    client = test_env["client"]
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rest, cust, rider = actors["restaurants"][0], actors["customers"][0], actors["riders"][0]

    # Seed rider online
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 12.9701, "lng": 77.5901},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "items": [{"name": "Burger", "qty": 1, "unit_price": 150}]},
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "sm-1"},
        )
    ).json()
    oid = order["id"]

    # Illegal jump: PLACED -> READY
    r_jump = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert r_jump.status_code == 409
    assert r_jump.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    # Cannot accept BEFORE payment succeeds
    r_unpaid = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert r_unpaid.status_code == 409
    assert r_unpaid.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Pay via signed webhook -> then ACCEPTED succeeds
    pay = await _pay_order(client, oid, order["total"], "evt_pay_sm_1")
    assert pay.status_code == 200

    r_acc = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert r_acc.status_code == 200
    assert r_acc.json()["status"] == "ACCEPTED"

    # Customer cannot mark READY (RBAC)
    r_forb = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert r_forb.status_code == 403

    # Restaurant marks READY -> async dispatch offers rider
    r_ready = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert r_ready.status_code == 200
    assert r_ready.json()["status"] == "READY"

    # Wait briefly for async dispatch worker
    offer = None
    for _ in range(30):
        off_resp = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        offers = off_resp.json()["offers"]
        if offers:
            offer = offers[0]
            break
        await asyncio.sleep(0.05)
    assert offer is not None and offer["order_id"] == oid

    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200

    # Rider picks up and delivers
    pu = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert pu.status_code == 200 and pu.json()["status"] == "PICKED_UP"

    # Cannot cancel after PICKED_UP
    cancel_bad = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "CANCELLED"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert cancel_bad.status_code == 409
    assert cancel_bad.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    dv = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert dv.status_code == 200 and dv.json()["status"] == "DELIVERED"

    # Terminal state rejects further transitions
    post_dv = await client.post(
        f"/api/orders/{oid}/status",
        json={"status": "CANCELLED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert post_dv.status_code == 409
