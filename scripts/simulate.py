#!/usr/bin/env python3
"""Tomato Live load & concurrency simulator (G2).

Creates N moving riders and M concurrent orders against a live Tomato Live server
(local or deployed), sends periodic GPS pings, fires signed HMAC payment webhooks,
advances orders through the full state machine, accepts dispatch offers, delivers
orders, and asserts ZERO double-assignments & ZERO capacity violations.

Examples:
    python scripts/simulate.py --orders 200 --riders 100
    python scripts/simulate.py --base-url https://your-app.onrender.com --orders 300 --riders 100 --duration 120
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import statistics
import time
from collections import Counter
from typing import Any, Dict, List

import httpx


def sign_webhook(secret: str, raw_body: bytes) -> str:
    ts = int(time.time())
    digest = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


class Simulator:
    def __init__(
        self,
        base_url: str,
        orders: int,
        riders: int,
        restaurants: int,
        duration: float,
        webhook_secret: str,
        rider_capacity: int,
        center_lat: float,
        center_lng: float,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.num_orders = orders
        self.num_riders = riders
        self.num_restaurants = restaurants
        self.duration = duration
        self.webhook_secret = webhook_secret
        self.rider_capacity = rider_capacity
        self.center_lat = center_lat
        self.center_lng = center_lng

        self.riders: List[Dict[str, Any]] = []
        self.restaurants: List[Dict[str, Any]] = []
        self.customers: List[Dict[str, Any]] = []
        self.rider_pos: Dict[str, List[float]] = {}
        self.assigned_orders: Dict[str, str] = {}  # order_id -> rider_id
        self.double_assignments: List[str] = []
        self.rider_active_orders: Dict[str, set[str]] = {}
        self.max_observed_load: Dict[str, int] = {}
        self.capacity_violations: List[str] = []
        self.dispatch_latencies_ms: List[float] = []
        self.errors: Counter[str] = Counter()
        self.delivered_count = 0
        self.created_count = 0
        self.stop_event = asyncio.Event()
        self.lock = asyncio.Lock()
        self._complete_tasks: set[asyncio.Task[None]] = set()

    async def bootstrap(self, client: httpx.AsyncClient) -> None:
        resp = await client.post(
            f"{self.base_url}/api/eval/actors",
            json={
                "riders": self.num_riders,
                "restaurants": self.num_restaurants,
                "customers": max(20, min(self.num_orders, 100)),
                "near": {"lat": self.center_lat, "lng": self.center_lng},
                "rider_capacity": self.rider_capacity,
            },
            timeout=30.0,
        )
        resp.raise_for_status()
        data = resp.json()
        self.riders = data["riders"]
        self.restaurants = data["restaurants"]
        self.customers = data["customers"]
        for r in self.riders:
            self.rider_pos[r["id"]] = [
                self.center_lat + random.uniform(-0.018, 0.018),
                self.center_lng + random.uniform(-0.018, 0.018),
            ]
            self.rider_active_orders[r["id"]] = set()
            self.max_observed_load[r["id"]] = 0

    async def rider_loop(self, client: httpx.AsyncClient, rider: Dict[str, Any]) -> None:
        rid = rider["id"]
        headers = {"Authorization": f"Bearer {rider['token']}"}
        while not self.stop_event.is_set():
            pos = self.rider_pos[rid]
            # Smooth random walk representing moving rider
            pos[0] += random.uniform(-0.0008, 0.0008)
            pos[1] += random.uniform(-0.0008, 0.0008)
            try:
                loc_r = await client.post(
                    f"{self.base_url}/api/riders/{rid}/location",
                    json={"lat": round(pos[0], 6), "lng": round(pos[1], 6), "speed_mps": random.uniform(5.0, 11.0)},
                    headers=headers,
                )
                if loc_r.status_code != 200:
                    self.errors[f"loc_{loc_r.status_code}"] += 1

                # Poll pending offers and accept
                off_r = await client.get(f"{self.base_url}/api/riders/{rid}/offers", headers=headers)
                if off_r.status_code == 200:
                    for offer in off_r.json().get("offers", []):
                        acc = await client.post(
                            f"{self.base_url}/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                            headers=headers,
                        )
                        if acc.status_code == 200:
                            oid = offer["order_id"]
                            async with self.lock:
                                if oid in self.assigned_orders and self.assigned_orders[oid] != rid:
                                    self.double_assignments.append(oid)
                                self.assigned_orders[oid] = rid
                                active = self.rider_active_orders[rid]
                                active.add(oid)
                                load = len(active)
                                self.max_observed_load[rid] = max(self.max_observed_load[rid], load)
                                if load > rider["capacity"]:
                                    self.capacity_violations.append(f"{rid}:{load}>{rider['capacity']}")
                            # Simulate quick pickup & delivery
                            t = asyncio.create_task(self._complete_order(client, rider, oid))
                            self._complete_tasks.add(t)
                            t.add_done_callback(self._complete_tasks.discard)
                        elif acc.status_code not in (409,):
                            self.errors[f"accept_{acc.status_code}"] += 1
            except Exception as exc:
                self.errors[f"rider_exc_{type(exc).__name__}"] += 1

            await asyncio.sleep(random.uniform(1.0, 2.5))

    async def _complete_order(self, client: httpx.AsyncClient, rider: Dict[str, Any], order_id: str) -> None:
        rid = rider["id"]
        headers = {"Authorization": f"Bearer {rider['token']}"}
        try:
            await asyncio.sleep(random.uniform(0.3, 1.0))
            pu = await client.post(
                f"{self.base_url}/api/orders/{order_id}/status",
                json={"status": "PICKED_UP"},
                headers=headers,
            )
            if pu.status_code != 200:
                self.errors[f"pickup_{pu.status_code}"] += 1
                return
            await asyncio.sleep(random.uniform(0.6, 1.8))
            dv = await client.post(
                f"{self.base_url}/api/orders/{order_id}/status",
                json={"status": "DELIVERED"},
                headers=headers,
            )
            if dv.status_code == 200:
                async with self.lock:
                    self.delivered_count += 1
                    self.rider_active_orders[rid].discard(order_id)
            else:
                self.errors[f"deliver_{dv.status_code}"] += 1
        except Exception as exc:
            self.errors[f"complete_exc_{type(exc).__name__}"] += 1

    async def run_single_order(self, client: httpx.AsyncClient, idx: int, sem: asyncio.Semaphore) -> None:
        async with sem:
            rest = self.restaurants[idx % len(self.restaurants)]
            cust = self.customers[idx % len(self.customers)]
            idem = f"sim-{int(time.time() * 1000)}-{idx}"
            try:
                # 1. Create order
                r_create = await client.post(
                    f"{self.base_url}/api/orders",
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": f"Dish #{idx % 8}", "quantity": random.randint(1, 2), "price": random.choice([120, 180, 240, 320])}],
                        "dropoff": {
                            "lat": round(self.center_lat + random.uniform(-0.02, 0.02), 6),
                            "lng": round(self.center_lng + random.uniform(-0.02, 0.02), 6),
                        },
                    },
                    headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem},
                )
                if r_create.status_code not in (200, 201):
                    self.errors[f"create_{r_create.status_code}"] += 1
                    return
                order = r_create.json()
                oid = order["id"]
                async with self.lock:
                    self.created_count += 1
                    if self.created_count % 50 == 0 or self.created_count == self.num_orders:
                        print(f"[sim] progress: created={self.created_count}/{self.num_orders} assigned={len(self.assigned_orders)} delivered={self.delivered_count}", flush=True)

                # 2. Signed payment webhook
                raw_wh = json.dumps(
                    {
                        "id": f"pay_{idem}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": order["total"]},
                    }
                ).encode("utf-8")
                r_wh = await client.post(
                    f"{self.base_url}/api/payments/webhook",
                    content=raw_wh,
                    headers={
                        "Content-Type": "application/json",
                        "X-Signature": sign_webhook(self.webhook_secret, raw_wh),
                    },
                )
                if r_wh.status_code != 200:
                    self.errors[f"webhook_{r_wh.status_code}"] += 1
                    return

                # 3. Restaurant ACCEPTED -> READY
                r_acc = await client.post(
                    f"{self.base_url}/api/orders/{oid}/status",
                    json={"status": "ACCEPTED"},
                    headers={"Authorization": f"Bearer {rest['token']}"},
                )
                if r_acc.status_code != 200:
                    self.errors[f"rest_accept_{r_acc.status_code}"] += 1
                    return
                ready_ts = time.perf_counter()
                r_ready = await client.post(
                    f"{self.base_url}/api/orders/{oid}/status",
                    json={"status": "READY"},
                    headers={"Authorization": f"Bearer {rest['token']}"},
                )
                if r_ready.status_code != 200:
                    self.errors[f"rest_ready_{r_ready.status_code}"] += 1
                    return

                # Wait briefly to measure assignment latency
                for _ in range(40):
                    async with self.lock:
                        if oid in self.assigned_orders:
                            self.dispatch_latencies_ms.append((time.perf_counter() - ready_ts) * 1000.0)
                            return
                    await asyncio.sleep(0.25)
            except Exception as exc:
                self.errors[f"order_exc_{type(exc).__name__}"] += 1

    async def run(self) -> int:
        started = time.perf_counter()
        limits = httpx.Limits(max_connections=250, max_keepalive_connections=120)
        is_local = "127.0.0.1" in self.base_url or "localhost" in self.base_url
        async with httpx.AsyncClient(limits=limits, timeout=20.0, trust_env=not is_local) as client:
            print(f"[sim] Bootstrapping {self.num_riders} riders, {self.num_restaurants} restaurants against {self.base_url}...", flush=True)
            await self.bootstrap(client)

            # Start moving riders first
            rider_tasks = [asyncio.create_task(self.rider_loop(client, r)) for r in self.riders]
            await asyncio.sleep(1.5)

            # Spread order creation cleanly across target window (capped for fast local runs)
            print(f"[sim] Dispatching {self.num_orders} orders...", flush=True)
            sem = asyncio.Semaphore(30)
            spread_delay = min(0.25, max(0.0, (self.duration * 0.45) / max(self.num_orders, 1)))
            order_tasks = []
            for i in range(self.num_orders):
                order_tasks.append(asyncio.create_task(self.run_single_order(client, i, sem)))
                if spread_delay > 0:
                    await asyncio.sleep(spread_delay)

            await asyncio.gather(*order_tasks)
            # Give riders time to finish remaining deliveries
            deadline = time.perf_counter() + min(30.0, max(8.0, self.duration * 0.35))
            while time.perf_counter() < deadline:
                if self.delivered_count >= self.created_count and self.created_count > 0:
                    break
                await asyncio.sleep(0.5)

            self.stop_event.set()
            await asyncio.gather(*rider_tasks, return_exceptions=True)
            if self._complete_tasks:
                await asyncio.gather(*list(self._complete_tasks), return_exceptions=True)

            elapsed = time.perf_counter() - started
            lats = sorted(self.dispatch_latencies_ms)
            p50 = statistics.median(lats) if lats else 0.0
            p95 = lats[min(len(lats) - 1, int(0.95 * len(lats)))] if lats else 0.0
            p99 = lats[min(len(lats) - 1, int(0.99 * len(lats)))] if lats else 0.0

            print("\n" + "=" * 60)
            print("  TOMATO LIVE — SIMULATION REPORT")
            print("=" * 60)
            print(f"  Elapsed             : {elapsed:.1f}s")
            print(f"  Orders created      : {self.created_count}/{self.num_orders}")
            print(f"  Orders assigned     : {len(self.assigned_orders)}")
            print(f"  Orders delivered    : {self.delivered_count}")
            print(f"  Double assignments  : {len(self.double_assignments)}  (MUST BE 0)")
            print(f"  Capacity violations : {len(self.capacity_violations)}  (MUST BE 0)")
            print(f"  Max rider load      : {max(self.max_observed_load.values(), default=0)} / {self.rider_capacity}")
            print(f"  Assign latency p50  : {p50:.0f} ms")
            print(f"  Assign latency p95  : {p95:.0f} ms")
            print(f"  Assign latency p99  : {p99:.0f} ms")
            if self.errors:
                print(f"  Errors              : {dict(self.errors)}")
            else:
                print("  Errors              : NONE")
            print("=" * 60)

            return 0 if (not self.double_assignments and not self.capacity_violations) else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load & dispatch concurrency simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="API base URL")
    parser.add_argument("--orders", type=int, default=200, help="Total orders to create (default: 200)")
    parser.add_argument("--riders", type=int, default=100, help="Number of moving riders (default: 100)")
    parser.add_argument("--restaurants", type=int, default=10, help="Number of restaurants")
    parser.add_argument("--duration", type=float, default=60.0, help="Approximate duration window in seconds")
    parser.add_argument("--rider-capacity", type=int, default=2, help="Max orders per rider")
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test", help="HMAC webhook secret")
    parser.add_argument("--lat", type=float, default=12.9716, help="City center latitude")
    parser.add_argument("--lng", type=float, default=77.5946, help="City center longitude")
    args = parser.parse_args()

    sim = Simulator(
        base_url=args.base_url,
        orders=args.orders,
        riders=args.riders,
        restaurants=args.restaurants,
        duration=args.duration,
        webhook_secret=args.webhook_secret,
        rider_capacity=args.rider_capacity,
        center_lat=args.lat,
        center_lng=args.lng,
    )
    raise SystemExit(asyncio.run(sim.run()))


if __name__ == "__main__":
    main()
