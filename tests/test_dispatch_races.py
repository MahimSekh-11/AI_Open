from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import pytest
from sqlalchemy import func, select, update

from app.db import utcnow
from app.models import DispatchOffer, Order, Rider, new_id
from app.security import sign_webhook_payload
from app.state_machine import OfferStatus, OrderStatus


async def _create_ready_order(client, rest, cust, idem_key: str, dropoff: dict | None = None) -> dict:
    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Thali", "qty": 1, "unit_price": 200}],
    }
    if dropoff:
        payload["dropoff"] = dropoff
    order = (
        await client.post(
            "/api/orders",
            json=payload,
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
        )
    ).json()
    raw = json.dumps(
        {
            "id": f"pay_{idem_key}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }
    ).encode()
    await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", raw),
        },
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    ready = await client.post(
        f"/api/orders/{order['id']}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert ready.status_code == 200
    return ready.json()


@pytest.mark.asyncio
async def test_accept_after_timeout_rejected_and_redispatched_to_next_rider(test_env):
    client = test_env["client"]
    db = test_env["db"]
    engine = test_env["engine"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    r1, r2 = actors["riders"][0], actors["riders"][1]
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    # r1 is closer than r2
    await client.post(
        f"/api/riders/{r1['id']}/location",
        json={"lat": 12.9718, "lng": 77.5948},
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        json={"lat": 12.9800, "lng": 77.6000},
        headers={"Authorization": f"Bearer {r2['token']}"},
    )

    order = await _create_ready_order(client, rest, cust, "timeout-1")
    oid = order["id"]

    # Wait for offer to r1
    offer1 = None
    for _ in range(30):
        offs = (
            await client.get(
                f"/api/riders/{r1['id']}/offers",
                headers={"Authorization": f"Bearer {r1['token']}"},
            )
        ).json()["offers"]
        if offs:
            offer1 = offs[0]
            break
        await asyncio.sleep(0.05)
    assert offer1 is not None and offer1["order_id"] == oid

    # Fast-forward expires_at into the past to simulate 30s timeout without sleeping 30s
    async with db.write_tx() as session:
        await session.execute(
            update(DispatchOffer)
            .where(DispatchOffer.id == offer1["offer_id"])
            .values(expires_at=utcnow() - timedelta(seconds=2))
        )

    # r1 tries to accept AFTER timeout -> MUST return 409 OFFER_EXPIRED!
    late = await client.post(
        f"/api/riders/{r1['id']}/offers/{offer1['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    assert late.status_code == 409
    assert late.json()["error"]["code"] == "OFFER_EXPIRED"

    # Re-dispatch sweep should now offer to r2 (next nearest rider)!
    await engine.dispatch_single_order(oid)
    offer2 = None
    for _ in range(30):
        offs = (
            await client.get(
                f"/api/riders/{r2['id']}/offers",
                headers={"Authorization": f"Bearer {r2['token']}"},
            )
        ).json()["offers"]
        if offs and offs[0]["order_id"] == oid:
            offer2 = offs[0]
            break
        await asyncio.sleep(0.05)
    assert offer2 is not None
    acc2 = await client.post(
        f"/api/riders/{r2['id']}/offers/{offer2['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r2['token']}"},
    )
    assert acc2.status_code == 200
    assert acc2.json()["rider_id"] == r2["id"]


@pytest.mark.asyncio
async def test_parallel_accept_race_zero_double_assignment(test_env):
    """Simulate 10 competing riders all racing to accept offers for the exact same order."""
    client = test_env["client"]
    db = test_env["db"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 10, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    riders = actors["riders"]
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    order = await _create_ready_order(client, rest, cust, "race-single-order")
    oid = order["id"]

    # Insert 10 simultaneous PENDING offers (simulating a worst-case bug/race in any external scheduler)
    created_offers = []
    async with db.write_tx() as session:
        await session.execute(
            update(DispatchOffer)
            .where(DispatchOffer.order_id == oid)
            .values(status=OfferStatus.CANCELLED.value)
        )
        for i, r in enumerate(riders):
            off_id = new_id("off")
            session.add(
                DispatchOffer(
                    id=off_id,
                    order_id=oid,
                    rider_id=r["id"],
                    status=OfferStatus.PENDING.value,
                    attempt_number=i + 1,
                    distance_km=0.2 + i * 0.1,
                    score=0.2 + i * 0.1,
                    expires_at=utcnow() + timedelta(seconds=30),
                )
            )
            created_offers.append((r, off_id))

    # Fire all 10 accepts simultaneously!
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{r['id']}/offers/{off_id}/accept",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
            for r, off_id in created_offers
        ]
    )

    winners = [res for res in results if res.status_code == 200]
    losers = [res for res in results if res.status_code == 409]
    assert len(winners) == 1, f"Expected exactly 1 winner, got {len(winners)}"
    assert len(losers) == 9

    # Verify DB-level invariants
    async with db.session() as session:
        accepted_count = (
            await session.execute(
                select(func.count(DispatchOffer.id)).where(
                    DispatchOffer.order_id == oid,
                    DispatchOffer.status == OfferStatus.ACCEPTED.value,
                )
            )
        ).scalar()
        assert accepted_count == 1
        fresh_order = await session.get(Order, oid)
        assert fresh_order.rider_id == winners[0].json()["rider_id"]


@pytest.mark.asyncio
async def test_rider_capacity_never_exceeded_under_parallel_accepts(test_env):
    client = test_env["client"]
    db = test_env["db"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    orders = [
        await _create_ready_order(client, rest, cust, f"cap-ord-{i}") for i in range(5)
    ]

    # Create 5 pending offers for the same rider (capacity=2)
    offer_ids = []
    async with db.write_tx() as session:
        for o in orders:
            await session.execute(
                update(DispatchOffer)
                .where(DispatchOffer.order_id == o["id"])
                .values(status=OfferStatus.CANCELLED.value)
            )
            off_id = new_id("off")
            session.add(
                DispatchOffer(
                    id=off_id,
                    order_id=o["id"],
                    rider_id=rider["id"],
                    status=OfferStatus.PENDING.value,
                    attempt_number=1,
                    distance_km=0.3,
                    score=0.3,
                    expires_at=utcnow() + timedelta(seconds=30),
                )
            )
            offer_ids.append(off_id)

    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{off_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for off_id in offer_ids
        ]
    )
    winners = [r for r in results if r.status_code == 200]
    rejected = [r for r in results if r.status_code == 409]
    assert len(winners) == 2
    assert len(rejected) == 3

    async with db.session() as session:
        fresh_rider = await session.get(Rider, rider["id"])
        assert fresh_rider.active_load == 2
        assert fresh_rider.active_load <= fresh_rider.capacity


@pytest.mark.asyncio
async def test_stress_100_riders_300_orders_zero_double_assignment(test_env):
    """High-concurrency stress test mirroring the evaluation benchmark."""
    client = test_env["client"]
    db = test_env["db"]
    store = test_env["store"]
    engine = test_env["engine"]

    base_lat, base_lng = 12.9716, 77.5946
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 100,
                "restaurants": 5,
                "customers": 10,
                "near": {"lat": base_lat, "lng": base_lng},
                "rider_capacity": 2,
            },
        )
    ).json()
    riders = actors["riders"]
    rests = actors["restaurants"]
    custs = actors["customers"]

    # Bring all 100 riders online across the city
    await asyncio.gather(
        *[
            store.set_rider_location(
                rider_id=r["id"],
                lat=base_lat + ((i % 10) - 5) * 0.002,
                lng=base_lng + ((i // 10) - 5) * 0.002,
                speed_mps=7.5,
            )
            for i, r in enumerate(riders)
        ]
    )

    # Seed 300 READY orders directly into DB + enqueue onto async dispatch queue
    order_ids = []
    async with db.write_tx() as session:
        now = utcnow()
        for i in range(300):
            rest = rests[i % len(rests)]
            cust = custs[i % len(custs)]
            oid = new_id("ord")
            session.add(
                Order(
                    id=oid,
                    customer_id=cust["id"],
                    restaurant_id=rest["id"],
                    status=OrderStatus.READY.value,
                    payment_status="PAID",
                    items=[{"name": "Bowl", "quantity": 1, "unit_price": 220.0, "line_total": 220.0}],
                    subtotal=220.0,
                    delivery_fee=25.0,
                    surge_multiplier=1.0,
                    total=245.0,
                    pickup_lat=base_lat + ((i % 5) * 0.0005),
                    pickup_lng=base_lng + ((i % 5) * 0.0005),
                    dropoff_lat=base_lat + ((i % 12) * 0.002),
                    dropoff_lng=base_lng + ((i % 8) * 0.002),
                    created_at=now,
                    updated_at=now,
                    paid_at=now,
                    accepted_at=now,
                    ready_at=now,
                )
            )
            order_ids.append(oid)

    # Dispatch all 300 orders concurrently through the engine!
    await asyncio.gather(*[engine.dispatch_single_order(oid) for oid in order_ids])

    # Collect all pending offers and accept concurrently across riders
    async with db.session() as session:
        offers = (
            await session.execute(
                select(DispatchOffer).where(DispatchOffer.status == OfferStatus.PENDING.value)
            )
        ).scalars().all()
    assert len(offers) > 0

    await asyncio.gather(
        *[engine.accept_offer(o.rider_id, o.id) for o in offers],
        return_exceptions=True,
    )

    # Verify ABSOLUTE invariants: ZERO double-assignments, ZERO capacity breaches!
    async with db.session() as session:
        dup_accepted = (
            await session.execute(
                select(DispatchOffer.order_id, func.count(DispatchOffer.id))
                .where(DispatchOffer.status == OfferStatus.ACCEPTED.value)
                .group_by(DispatchOffer.order_id)
                .having(func.count(DispatchOffer.id) > 1)
            )
        ).all()
        assert len(dup_accepted) == 0, f"DOUBLE ASSIGNMENT DETECTED: {dup_accepted}"

        cap_violations = (
            await session.execute(
                select(Rider.id, Rider.active_load, Rider.capacity).where(
                    (Rider.active_load > Rider.capacity) | (Rider.active_load < 0)
                )
            )
        ).all()
        assert len(cap_violations) == 0, f"CAPACITY VIOLATION DETECTED: {cap_violations}"

        assigned_count = (
            await session.execute(
                select(func.count(Order.id)).where(Order.rider_id.is_not(None))
            )
        ).scalar()
        assert assigned_count > 0
