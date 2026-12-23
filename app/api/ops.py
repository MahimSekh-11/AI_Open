from __future__ import annotations

from collections import Counter
from typing import Any, Dict, List

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select

from app.api.deps import CurrentActor, get_current_actor, require_roles
from app.db import get_db, iso_utc
from app.models import DispatchOffer, Order, Restaurant, Rider
from app.services.ai_support import SupportTools
from app.services.dispatch import get_dispatch_engine
from app.services.store import get_store
from app.services.surge import compute_surge_snapshot
from app.state_machine import OfferStatus, OrderStatus, Role

router = APIRouter(prefix="/api", tags=["Operations & Catalog"])


@router.get("/restaurants")
async def list_restaurants(
    limit: int = Query(default=50, ge=1, le=200),
) -> Dict[str, Any]:
    """List available restaurants."""
    db = get_db()
    async with db.session() as session:
        rows = (
            await session.execute(select(Restaurant).order_by(Restaurant.created_at.desc()).limit(limit))
        ).scalars().all()
    return {
        "restaurants": [
            {
                "id": r.id,
                "name": r.name,
                "lat": r.lat,
                "lng": r.lng,
                "avg_prep_minutes": r.avg_prep_minutes,
                "is_open": r.is_open,
            }
            for r in rows
        ]
    }


@router.get("/ops/surge")
async def ops_surge() -> Dict[str, Any]:
    """Live dynamic surge multiplier based on city demand vs online rider slots."""
    db = get_db()
    async with db.session() as session:
        return await compute_surge_snapshot(session)


@router.get("/ops/summary")
async def ops_summary() -> Dict[str, Any]:
    """Public aggregate telemetry summary (no PII) for the live demo console."""
    store = get_store()
    engine = get_dispatch_engine()
    db = get_db()
    async with db.session() as session:
        surge = await compute_surge_snapshot(session, store, use_cache=True)
    snap = engine.metrics.snapshot()
    return {
        "store_backend": store.backend_name,
        "online_riders": await store.count_online_riders(),
        "queue_depth": await store.queue_depth(),
        "surge": surge,
        "location_telemetry": store.location_telemetry(),
        "dispatch": {
            "offers_created": snap["offers_created"],
            "offers_accepted": snap["offers_accepted"],
            "batches_formed": snap["batches_formed"],
            "races_rejected": snap["races_rejected"],
            "capacity_rejections": snap["capacity_rejections"],
            "expired_accept_rejections": snap["expired_accept_rejections"],
            "assignment_latency_ms": snap["assignment_latency_ms"],
        },
    }


@router.get("/ops/metrics")
async def ops_metrics(
    _actor: CurrentActor = Depends(require_roles(Role.ADMIN)),
) -> Dict[str, Any]:
    """Live operational metrics for dispatch latency, concurrency safety, surge, and fleet."""
    db = get_db()
    store = get_store()
    engine = get_dispatch_engine()

    async with db.session() as session:
        status_rows = (
            await session.execute(
                select(Order.status, func.count(Order.id)).group_by(Order.status)
            )
        ).all()
        order_counts = {st: int(cnt) for st, cnt in status_rows}

        surge = await compute_surge_snapshot(session, store)
        total_riders = int((await session.execute(select(func.count(Rider.id)))).scalar() or 0)
        pending_offers = int(
            (
                await session.execute(
                    select(func.count(DispatchOffer.id)).where(
                        DispatchOffer.status == OfferStatus.PENDING.value
                    )
                )
            ).scalar()
            or 0
        )

    return {
        "store_backend": store.backend_name,
        "queue_depth": await store.queue_depth(),
        "online_riders": await store.count_online_riders(),
        "total_riders": total_riders,
        "pending_offers": pending_offers,
        "orders_by_status": order_counts,
        "surge": surge,
        "location_telemetry": store.location_telemetry(),
        "dispatch": engine.metrics.snapshot(),
    }


@router.get("/ops/delays")
async def ops_delays(
    limit: int = Query(default=100, ge=1, le=500),
    _actor: CurrentActor = Depends(require_roles(Role.ADMIN)),
) -> Dict[str, Any]:
    """Classify delay reasons across active orders for ops triage."""
    db = get_db()
    store = get_store()
    breakdown: Counter[str] = Counter()
    delayed_orders: List[Dict[str, Any]] = []

    async with db.session() as session:
        active_orders = (
            await session.execute(
                select(Order)
                .where(
                    Order.status.in_(
                        [
                            OrderStatus.PLACED.value,
                            OrderStatus.ACCEPTED.value,
                            OrderStatus.READY.value,
                            OrderStatus.PICKED_UP.value,
                        ]
                    )
                )
                .order_by(Order.created_at.asc())
                .limit(limit)
            )
        ).scalars().all()

        tools = SupportTools(session, store=store)
        for order in active_orders:
            classification = await tools.classify_delay_reason(order.id)
            code = classification["code"]
            breakdown[code] += 1
            if classification.get("is_delayed"):
                delayed_orders.append(
                    {
                        "order_id": order.id,
                        "status": order.status,
                        "rider_id": order.rider_id,
                        "reason_code": code,
                        "reason_label": classification["label"],
                        "confidence": classification["confidence"],
                        "evidence": classification["evidence"],
                        "created_at": iso_utc(order.created_at),
                    }
                )

    return {
        "total_active_checked": len(active_orders),
        "delayed_count": len(delayed_orders),
        "breakdown": dict(breakdown),
        "delayed_orders": delayed_orders,
    }


@router.get("/ops/integrity")
async def ops_integrity(
    _actor: CurrentActor = Depends(require_roles(Role.ADMIN)),
) -> Dict[str, Any]:
    """Verify live database invariants: zero double-assignments & zero capacity violations."""
    db = get_db()
    async with db.session() as session:
        # Check any order with >1 ACCEPTED dispatch offer
        dup_accepted = (
            await session.execute(
                select(DispatchOffer.order_id, func.count(DispatchOffer.id))
                .where(DispatchOffer.status == OfferStatus.ACCEPTED.value)
                .group_by(DispatchOffer.order_id)
                .having(func.count(DispatchOffer.id) > 1)
            )
        ).all()

        # Check any rider with active_load > capacity or < 0
        cap_violations = (
            await session.execute(
                select(Rider.id, Rider.active_load, Rider.capacity).where(
                    (Rider.active_load > Rider.capacity) | (Rider.active_load < 0)
                )
            )
        ).all()

    return {
        "ok": len(dup_accepted) == 0 and len(cap_violations) == 0,
        "double_assigned_orders": [{"order_id": oid, "accepted_count": cnt} for oid, cnt in dup_accepted],
        "capacity_violations": [
            {"rider_id": rid, "active_load": load, "capacity": cap}
            for rid, load, cap in cap_violations
        ],
    }
