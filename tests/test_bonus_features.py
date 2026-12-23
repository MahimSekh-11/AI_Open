from __future__ import annotations

import asyncio
import json
import os

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.main import create_app
from app.security import sign_webhook_payload


@pytest.mark.asyncio
async def test_bonus_route_batching_two_orders_to_one_rider(test_env):
    client = test_env["client"]
    engine = test_env["engine"]

    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"][0], actors["customers"][1]

    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 12.9717, "lng": 77.5947, "speed_mps": 7.0},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    order_ids = []
    for idx, (cust, drop) in enumerate(
        [
            (c1, {"lat": 12.9800, "lng": 77.6000}),
            (c2, {"lat": 12.9810, "lng": 77.6010}),
        ]
    ):
        o = (
            await client.post(
                "/api/orders",
                json={"restaurant_id": rest["id"], "items": [{"name": "Roll", "qty": 1, "unit_price": 140}], "dropoff": drop},
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"batch-{idx}"},
            )
        ).json()
        raw = json.dumps(
            {"id": f"pay_batch_{idx}", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": o["total"]}}
        ).encode()
        await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", raw)},
        )
        await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        order_ids.append(o["id"])

    # Mark first order READY and accept it (rider active_load becomes 1)
    await client.post(
        f"/api/orders/{order_ids[0]}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    offs1 = []
    for _ in range(30):
        offs1 = (
            await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
        ).json()["offers"]
        if offs1:
            break
        await asyncio.sleep(0.05)
    assert len(offs1) >= 1
    acc1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offs1[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc1.status_code == 200

    # Now mark second order on the SAME route READY -> must be BATCHED to the same rider!
    await client.post(
        f"/api/orders/{order_ids[1]}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    offs2 = []
    for _ in range(30):
        offs2 = (
            await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
        ).json()["offers"]
        if offs2:
            break
        await asyncio.sleep(0.05)
    assert len(offs2) == 1
    assert offs2[0]["batch_order_id"] == order_ids[0]

    acc2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offs2[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc2.status_code == 200
    assert acc2.json()["batch_id"] is not None
    assert acc2.json()["active_load"] == 2


@pytest.mark.asyncio
async def test_bonus_surge_multiplier_and_rate_limiting(test_env):
    client = test_env["client"]
    # Surge endpoint reports elevated/peak when orders exist with 0 riders
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rest, cust = actors["restaurants"][0], actors["customers"][0]
    for i in range(4):
        o = (
            await client.post(
                "/api/orders",
                json={"restaurant_id": rest["id"], "items": [{"name": "Cake", "qty": 1, "unit_price": 200}]},
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"surge-{i}"},
            )
        ).json()
        raw = json.dumps(
            {"id": f"pay_s_{i}", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": o["total"]}}
        ).encode()
        await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": sign_webhook_payload("whsec_aiopen_r2_test", raw)},
        )
        await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )

    surge = (await client.get("/api/ops/surge")).json()
    assert surge["multiplier"] > 1.0
    assert surge["unassigned_ready_orders"] == 4

    # Rate limit test with tight limit
    os.environ["ENABLE_RATE_LIMIT"] = "true"
    os.environ["RATE_LIMIT_DEFAULT_PER_MIN"] = "5"
    get_settings.cache_clear()
    try:
        rl_app = create_app()
        async with AsyncClient(transport=ASGITransport(app=rl_app), base_url="http://rl") as rl_client:
            statuses = []
            for _ in range(7):
                resp = await rl_client.get("/api/restaurants")
                statuses.append(resp.status_code)
            assert 429 in statuses
    finally:
        os.environ["ENABLE_RATE_LIMIT"] = "false"
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_ops_summary_telemetry_and_postgres_url_normalization(test_env):
    from app.config import Settings

    s1 = Settings(database_url="postgres://user:pass@host:5432/db")
    s2 = Settings(database_url="postgresql://user:pass@host:5432/db")
    assert s1.database_url == "postgresql+asyncpg://user:pass@host:5432/db"
    assert s2.database_url == "postgresql+asyncpg://user:pass@host:5432/db"

    client = test_env["client"]
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    r = actors["riders"][0]
    for i in range(4):
        await client.post(
            f"/api/riders/{r['id']}/location",
            json={"lat": 12.97 + i * 0.0001, "lng": 77.59 + i * 0.0001},
            headers={"Authorization": f"Bearer {r['token']}"},
        )

    summary = (await client.get("/api/ops/summary")).json()
    lt = summary["location_telemetry"]
    assert lt["pings_total"] >= 4
    assert lt["db_flushes_total"] == 1
    assert lt["sql_write_reduction_pct"] >= 75.0
