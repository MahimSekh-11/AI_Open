from __future__ import annotations

import asyncio
import json

import pytest

from app.security import sign_webhook_payload
from app.services.geo import compute_eta


@pytest.mark.asyncio
async def test_eta_updates_as_rider_approaches_dropoff():
    pickup = (12.9716, 77.5946)
    dropoff = (12.9900, 77.6100)

    eta_far = compute_eta(
        status="PICKED_UP",
        pickup_lat=pickup[0],
        pickup_lng=pickup[1],
        dropoff_lat=dropoff[0],
        dropoff_lng=dropoff[1],
        rider_lat=12.9720,
        rider_lng=77.5950,
        rider_speed_mps=8.0,
    )
    eta_mid = compute_eta(
        status="PICKED_UP",
        pickup_lat=pickup[0],
        pickup_lng=pickup[1],
        dropoff_lat=dropoff[0],
        dropoff_lng=dropoff[1],
        rider_lat=12.9810,
        rider_lng=77.6020,
        rider_speed_mps=8.0,
    )
    eta_close = compute_eta(
        status="PICKED_UP",
        pickup_lat=pickup[0],
        pickup_lng=pickup[1],
        dropoff_lat=dropoff[0],
        dropoff_lng=dropoff[1],
        rider_lat=12.9890,
        rider_lng=77.6090,
        rider_speed_mps=8.0,
    )

    assert eta_far["eta_seconds"] > eta_mid["eta_seconds"] > eta_close["eta_seconds"]
    assert eta_far["distance_remaining_km"] > eta_mid["distance_remaining_km"] > eta_close["distance_remaining_km"]


@pytest.mark.asyncio
async def test_realtime_pubsub_delivers_status_and_location_events(test_env):
    client = test_env["client"]
    store = test_env["store"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest, cust, rider = actors["restaurants"][0], actors["customers"][0], actors["riders"][0]

    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 12.9718, "lng": 77.5948, "speed_mps": 7.0},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Noodles", "qty": 1, "unit_price": 190}],
                "dropoff": {"lat": 12.9850, "lng": 77.6100},
            },
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "rt-1"},
        )
    ).json()
    oid = order["id"]

    received = []

    async def _subscriber():
        async for ev in store.subscribe_order_events(oid, keepalive_seconds=2.0):
            if ev is not None:
                received.append(ev)
                if ev.get("event") == "rider.location":
                    break

    sub_task = asyncio.create_task(_subscriber())
    await asyncio.sleep(0.05)

    # Pay -> Accept -> Ready -> Assign -> Move rider
    raw = json.dumps(
        {"id": "pay_rt_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": order["total"]}}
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

    for _ in range(30):
        offs = (
            await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
        ).json()["offers"]
        if offs:
            await client.post(
                f"/api/riders/{rider['id']}/offers/{offs[0]['offer_id']}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            break
        await asyncio.sleep(0.05)

    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 12.9750, "lng": 77.6000, "speed_mps": 9.0},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    await asyncio.wait_for(sub_task, timeout=3.0)
    event_names = [e["event"] for e in received]
    assert "payment.succeeded" in event_names
    assert "status.changed" in event_names
    assert "dispatch.assigned" in event_names
    assert "rider.location" in event_names
    loc_ev = next(e for e in received if e["event"] == "rider.location")
    assert loc_ev["data"]["eta"]["eta_seconds"] > 0
