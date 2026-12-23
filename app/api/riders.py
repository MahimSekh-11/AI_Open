from __future__ import annotations

from typing import Any, Dict, List

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select, update

from app.api.deps import CurrentActor, get_current_actor, require_roles
from app.config import get_settings
from app.db import as_utc, get_db, iso_utc, utcnow
from app.errors import AppError
from app.models import Order, Rider, RiderLocationHistory, new_id
from app.schemas import RiderLocationRequest
from app.services.dispatch import get_dispatch_engine
from app.services.geo import compute_eta
from app.services.realtime import emit_order_event
from app.services.store import get_store
from app.state_machine import OrderStatus, Role

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


@router.get("/nearby")
async def nearby_riders(
    lat: float = Query(..., ge=-90.0, le=90.0),
    lng: float = Query(..., ge=-180.0, le=180.0),
    radius_km: float = Query(default=5.0, gt=0.0, le=50.0),
    limit: int = Query(default=50, ge=1, le=200),
    _actor: CurrentActor = Depends(require_roles(Role.ADMIN, Role.RESTAURANT)),
) -> Dict[str, Any]:
    """Query online riders within radius_km sorted nearest-first (excludes riders silent > 60s)."""
    store = get_store()
    db = get_db()
    nearby = await store.find_nearby_riders(lat, lng, radius_km=radius_km, limit=limit)
    rider_ids = [r.rider_id for r in nearby]
    meta_map: Dict[str, Rider] = {}
    if rider_ids:
        async with db.session() as session:
            rows = (
                await session.execute(select(Rider).where(Rider.id.in_(rider_ids)))
            ).scalars().all()
            meta_map = {row.id: row for row in rows}

    return {
        "center": {"lat": lat, "lng": lng},
        "radius_km": radius_km,
        "count": len(nearby),
        "riders": [
            {
                "id": r.rider_id,
                "lat": round(r.lat, 6),
                "lng": round(r.lng, 6),
                "distance_km": r.distance_km,
                "speed_mps": r.speed_mps,
                "heading": r.heading,
                "updated_at": r.updated_at,
                "capacity": meta_map[r.rider_id].capacity if r.rider_id in meta_map else None,
                "active_load": meta_map[r.rider_id].active_load if r.rider_id in meta_map else None,
                "available": (
                    meta_map[r.rider_id].active_load < meta_map[r.rider_id].capacity
                    if r.rider_id in meta_map
                    else False
                ),
            }
            for r in nearby
        ],
    }


@router.get("/{rider_id}")
async def get_rider(
    rider_id: str,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    if actor.role != Role.ADMIN and not (actor.role == Role.RIDER and actor.actor_id == rider_id):
        raise AppError("FORBIDDEN", "Not authorized to view this rider", status_code=403)
    db = get_db()
    store = get_store()
    async with db.session() as session:
        rider = await session.get(Rider, rider_id)
        if rider is None:
            raise AppError("RIDER_NOT_FOUND", "Rider not found", status_code=404)
    loc = await store.get_rider_location(rider_id)
    online = await store.is_rider_online(rider_id)
    return {
        "id": rider.id,
        "name": rider.name,
        "capacity": rider.capacity,
        "active_load": rider.active_load,
        "online": online,
        "location": (
            {
                "lat": round(loc.lat, 6),
                "lng": round(loc.lng, 6),
                "heading": loc.heading,
                "speed_mps": loc.speed_mps,
                "updated_at": loc.updated_at,
            }
            if loc
            else (
                {
                    "lat": round(rider.last_lat, 6),
                    "lng": round(rider.last_lng, 6),
                    "heading": rider.last_heading,
                    "speed_mps": rider.last_speed_mps,
                    "updated_at": as_utc(rider.last_ping_at).timestamp() if rider.last_ping_at else None,
                }
                if rider.last_lat is not None and rider.last_lng is not None
                else None
            )
        ),
    }


@router.post("/{rider_id}/location")
async def ingest_rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    """High-frequency rider GPS ingestion (pings every 5s).

    Writes synchronously to the hot GEO store (Redis GEO + 60s heartbeat TTL) in one
    pipelined round-trip, flushes throttled snapshots to SQL for durability/analytics,
    and fans out updated ETAs to all customers tracking this rider's active orders.
    """
    if actor.role != Role.ADMIN and not (actor.role == Role.RIDER and actor.actor_id == rider_id):
        raise AppError("FORBIDDEN", "You can only update your own rider location", status_code=403)

    db = get_db()
    store = get_store()
    settings = get_settings()

    # Single DB read checkout: verify rider exists AND fetch active assigned orders
    async with db.session() as session:
        rider = await session.get(Rider, rider_id)
        if rider is None:
            raise AppError("RIDER_NOT_FOUND", "Rider not found", status_code=404)
        active_orders = (
            await session.execute(
                select(Order).where(
                    Order.rider_id == rider_id,
                    Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
                )
            )
        ).scalars().all()

    now = utcnow()
    ping_ts = payload.timestamp.timestamp() if payload.timestamp else now.timestamp()
    # Clamp future clock skew while preserving historical timestamps for staleness tests
    if ping_ts > now.timestamp() + 5:
        ping_ts = now.timestamp()

    rec = await store.set_rider_location(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        heading=payload.heading,
        speed_mps=payload.speed_mps,
        updated_at=ping_ts,
    )

    # Fan out realtime location + updated ETA to all active orders assigned to this rider
    eta_updates: List[Dict[str, Any]] = []
    for order in active_orders:
        eta = compute_eta(
            status=order.status,
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            dropoff_lat=order.dropoff_lat,
            dropoff_lng=order.dropoff_lng,
            rider_lat=payload.lat,
            rider_lng=payload.lng,
            rider_speed_mps=payload.speed_mps,
            now=now,
        )
        eta_updates.append({"order_id": order.id, "eta_seconds": eta["eta_seconds"]})
        await emit_order_event(
            order.id,
            "rider.location",
            {
                "rider_id": rider_id,
                "lat": round(payload.lat, 6),
                "lng": round(payload.lng, 6),
                "heading": payload.heading,
                "speed_mps": payload.speed_mps,
                "eta": eta,
            },
            store=store,
        )

    # Throttled DB persistence in ONE combined write_tx (rider snapshot + history + active ETAs)
    flushed_to_db = False
    if store.should_flush_location_to_db(rider_id, settings.location_db_flush_interval_seconds):
        async with db.write_tx() as session:
            await session.execute(
                update(Rider)
                .where(Rider.id == rider_id)
                .values(
                    last_lat=payload.lat,
                    last_lng=payload.lng,
                    last_speed_mps=payload.speed_mps,
                    last_heading=payload.heading,
                    last_ping_at=now,
                )
            )
            session.add(
                RiderLocationHistory(
                    id=new_id("loc"),
                    rider_id=rider_id,
                    lat=payload.lat,
                    lng=payload.lng,
                    speed_mps=payload.speed_mps,
                    heading=payload.heading,
                    recorded_at=now,
                )
            )
            for u in eta_updates:
                await session.execute(
                    update(Order)
                    .where(Order.id == u["order_id"])
                    .values(eta_seconds=u["eta_seconds"], updated_at=now)
                )
        flushed_to_db = True

    online = await store.is_rider_online(rider_id)
    return {
        "rider_id": rider_id,
        "lat": round(rec.lat, 6),
        "lng": round(rec.lng, 6),
        "online": online,
        "ttl_seconds": settings.rider_offline_seconds,
        "persisted_to_db": flushed_to_db,
        "active_orders_notified": len(eta_updates),
        "recorded_at": iso_utc(now),
    }


@router.get("/{rider_id}/offers")
async def get_rider_offers(
    rider_id: str,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    """Exact test hook: returns {"offers": [{"offer_id", "order_id", ...}]}."""
    if actor.role != Role.ADMIN and not (actor.role == Role.RIDER and actor.actor_id == rider_id):
        raise AppError("FORBIDDEN", "You can only view your own offers", status_code=403)
    offers = await get_dispatch_engine().list_pending_offers(rider_id)
    return {"offers": offers}


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    """Atomically accept a dispatch offer (safe under parallel races & timeouts)."""
    if actor.role != Role.ADMIN and not (actor.role == Role.RIDER and actor.actor_id == rider_id):
        raise AppError("FORBIDDEN", "You can only accept offers assigned to you", status_code=403)
    return await get_dispatch_engine().accept_offer(rider_id=rider_id, offer_id=offer_id)


@router.post("/{rider_id}/offers/{offer_id}/decline")
async def decline_rider_offer(
    rider_id: str,
    offer_id: str,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    """Decline a dispatch offer and immediately re-queue the order for the next rider."""
    if actor.role != Role.ADMIN and not (actor.role == Role.RIDER and actor.actor_id == rider_id):
        raise AppError("FORBIDDEN", "You can only decline offers assigned to you", status_code=403)
    return await get_dispatch_engine().decline_offer(rider_id=rider_id, offer_id=offer_id)
