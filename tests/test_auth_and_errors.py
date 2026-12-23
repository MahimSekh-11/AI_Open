from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_eval_actors_exact_contract(test_env):
    client = test_env["client"]
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 2,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["riders"]) == 3
    assert len(data["restaurants"]) == 2
    assert len(data["customers"]) == 2
    for r in data["riders"]:
        assert set(r.keys()) == {"id", "token", "capacity"}
        assert r["capacity"] == 2
    for x in data["restaurants"] + data["customers"]:
        assert set(x.keys()) == {"id", "token"}


@pytest.mark.asyncio
async def test_auth_lifecycle_and_unified_error_format(test_env):
    client = test_env["client"]

    # Register customer
    reg = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "password123",
            "name": "Alice",
            "role": "customer",
        },
    )
    assert reg.status_code == 201
    token = reg.json()["access_token"]

    # Duplicate email returns unified 409 error envelope
    dup = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "password123",
            "name": "Alice",
            "role": "customer",
        },
    )
    assert dup.status_code == 409
    err = dup.json()["error"]
    assert err["code"] == "EMAIL_ALREADY_EXISTS"
    assert "request_id" in err and "message" in err

    # Login
    login = await client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "password123"},
    )
    assert login.status_code == 200
    assert login.json()["role"] == "customer"

    # Profile
    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["email"] == "alice@example.com"

    # Missing auth -> unified 401
    unauth = await client.get("/api/orders")
    assert unauth.status_code == 401
    assert unauth.json()["error"]["code"] == "AUTHENTICATION_REQUIRED"

    # Customer forbidden from ops metrics -> unified 403
    forb = await client.get("/api/ops/metrics", headers={"Authorization": f"Bearer {token}"})
    assert forb.status_code == 403
    assert forb.json()["error"]["code"] == "FORBIDDEN"

    # Validation error -> unified 422
    bad = await client.post(
        "/api/auth/register",
        json={"email": "not-an-email", "password": "123", "name": "", "role": "customer"},
    )
    assert bad.status_code == 422
    assert bad.json()["error"]["code"] == "VALIDATION_ERROR"

    # OpenAPI docs available
    docs = await client.get("/docs")
    assert docs.status_code == 200
