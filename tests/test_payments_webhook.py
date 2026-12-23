from __future__ import annotations

import json
import time

import pytest

from app.security import sign_webhook_payload


@pytest.mark.asyncio
async def test_payment_webhook_signature_replay_and_idempotency(test_env):
    client = test_env["client"]
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "items": [{"name": "Pizza", "qty": 1, "unit_price": 300}]},
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "wh-test-1"},
        )
    ).json()
    oid, total = order["id"], order["total"]

    raw_body = json.dumps(
        {
            "id": "evt_pay_valid_1",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": total},
        }
    ).encode("utf-8")

    # 1. Missing signature -> 401
    r_miss = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )
    assert r_miss.status_code == 401
    assert r_miss.json()["error"]["code"] == "MISSING_WEBHOOK_SIGNATURE"

    # 2. Forged signature (wrong secret) -> 401
    bad_sig = sign_webhook_payload("whsec_wrong_secret", raw_body)
    r_forged = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": bad_sig},
    )
    assert r_forged.status_code == 401
    assert r_forged.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 3. Tampered body with valid signature -> 401
    good_sig = sign_webhook_payload("whsec_aiopen_r2_test", raw_body)
    tampered = raw_body.replace(str(total).encode(), b"1.0")
    r_tamper = await client.post(
        "/api/payments/webhook",
        content=tampered,
        headers={"Content-Type": "application/json", "X-Signature": good_sig},
    )
    assert r_tamper.status_code == 401

    # 4. Replayed expired timestamp (> 5 min old) -> 401
    old_sig = sign_webhook_payload("whsec_aiopen_r2_test", raw_body, timestamp=int(time.time()) - 900)
    r_replay = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": old_sig},
    )
    assert r_replay.status_code == 401
    assert r_replay.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"

    # 5. Amount mismatch -> 400
    mismatch_raw = json.dumps(
        {
            "id": "evt_pay_mismatch",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": total + 50.0},
        }
    ).encode("utf-8")
    r_mis = await client.post(
        "/api/payments/webhook",
        content=mismatch_raw,
        headers={
            "Content-Type": "application/json",
            "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", mismatch_raw),
        },
    )
    assert r_mis.status_code == 400
    assert r_mis.json()["error"]["code"] == "PAYMENT_AMOUNT_MISMATCH"

    # 6. Valid signed webhook -> 200 processed
    r_ok = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": good_sig},
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["status"] == "processed"
    assert r_ok.json()["idempotent_replay"] is False

    # 7. Duplicate webhook replay -> 200 duplicate (idempotent!)
    r_dup = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": good_sig},
    )
    assert r_dup.status_code == 200
    assert r_dup.json()["status"] == "duplicate"
    assert r_dup.json()["idempotent_replay"] is True

    # Order is PAID, still PLACED until restaurant accepts!
    fetched = (
        await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})
    ).json()
    assert fetched["payment_status"] == "PAID"
    assert fetched["status"] == "PLACED"
