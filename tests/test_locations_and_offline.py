from __future__ import annotations

import asyncio
import json

import pytest

from app.security import sign_webhook_payload


@pytest.mark.asyncio
async def test_location_nearest_query_and_60s_offline_detection(test_env):
    client = test_env["client"]
    store = test_env["store"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    near_rider, far_rider = actors["riders"][0], actors["riders"][1]
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    # Near rider pings 100m away, far rider pings 2km away
    await client.post(
        f"/api/riders/{near_rider['id']}/location",
        json={"lat": 12.9720, "lng": 77.5950, "speed_mps": 7.0},
        headers={"Authorization": f"Bearer {near_rider['token']}"},
    )
    await client.post(
        f"/api/riders/{far_rider['id']}/location",
        json={"lat": 12.9890, "lng": 77.6050, "speed_mps": 7.0},
        headers={"Authorization": f"Bearer {far_rider['token']}"},
    )

    nearby = (
        await client.get(
            "/api/riders/nearby?lat=12.9716&lng=77.5946&radius_km=5",
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
    ).json()
    assert nearby["count"] == 2
    assert nearby["riders"][0]["id"] == near_rider["id"]

    # Simulate near_rider silent for 65 seconds (> 60s threshold) -> goes offline!
    await store.mark_rider_stale_for_test(near_rider["id"], age_seconds=65.0)
    assert not await store.is_rider_online(near_rider["id"])
    assert await store.is_rider_online(far_rider["id"])

    nearby_after = (
        await client.get(
            "/api/riders/nearby?lat=12.9716&lng=77.5946&radius_km=5",
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
    ).json()
    assert nearby_after["count"] == 1
    assert nearby_after["riders"][0]["id"] == far_rider["id"]

    # Place & prepare order -> dispatch MUST skip offline near_rider and offer to far_rider!
    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "items": [{"name": "Pasta", "qty": 1, "unit_price": 250}]},
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "off-1"},
        )
    ).json()
    raw = json.dumps(
        {"id": "pay_off_1", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": order["total"]}}
    ).encode()
    await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", raw)},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )

    found_far = False
    for _ in range(30):
        off = (
            await client.get(
                f"/api/riders/{far_rider['id']}/offers",
                headers={"Authorization": f"Bearer {far_rider['token']}"},
            )
        ).json()["offers"]
        if off and off[0]["order_id"] == order["id"]:
            found_far = True
            break
        await asyncio.sleep(0.05)
    assert found_far, "Expected far_rider to receive offer after near_rider went offline"
