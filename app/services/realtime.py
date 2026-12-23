from __future__ import annotations

from typing import Any, Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from app.db import iso_utc, utcnow
from app.models import Order, OrderEvent, new_id
from app.services.store import RealtimeStore, get_store


def serialize_order(
    order: Order,
    rider_location: Optional[Dict[str, Any]] = None,
    eta: Optional[Dict[str, Any]] = None,
    events: Optional[list[dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Canonical Order JSON — always includes id, status, and total."""
    data: Dict[str, Any] = {
        "id": order.id,
        "status": order.status,
        "total": round(float(order.total), 2),
        "subtotal": round(float(order.subtotal), 2),
        "delivery_fee": round(float(order.delivery_fee), 2),
        "surge_multiplier": round(float(order.surge_multiplier), 2),
        "payment_status": order.payment_status,
        "payment_ref": order.payment_ref,
        "customer_id": order.customer_id,
        "restaurant_id": order.restaurant_id,
        "rider_id": order.rider_id,
        "items": order.items,
        "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
        "notes": order.notes,
        "batch_id": order.batch_id,
        "eta_seconds": eta["eta_seconds"] if eta else order.eta_seconds,
        "eta_minutes": eta["eta_minutes"] if eta else (round(order.eta_seconds / 60.0, 1) if order.eta_seconds is not None else None),
        "estimated_arrival_at": eta["estimated_arrival_at"] if eta else None,
        "eta_phase": eta["phase"] if eta else None,
        "delay_reason": order.delay_reason,
        "dispatch_attempts": order.dispatch_attempts,
        "cancellation_reason": order.cancellation_reason,
        "created_at": iso_utc(order.created_at),
        "updated_at": iso_utc(order.updated_at),
        "paid_at": iso_utc(order.paid_at),
        "accepted_at": iso_utc(order.accepted_at),
        "ready_at": iso_utc(order.ready_at),
        "assigned_at": iso_utc(order.assigned_at),
        "picked_up_at": iso_utc(order.picked_up_at),
        "delivered_at": iso_utc(order.delivered_at),
        "cancelled_at": iso_utc(order.cancelled_at),
    }
    if rider_location is not None:
        data["rider_location"] = rider_location
    if events is not None:
        data["events"] = events
    return data


async def record_order_event(
    session: AsyncSession,
    order_id: str,
    event_type: str,
    from_status: Optional[str] = None,
    to_status: Optional[str] = None,
    actor_id: Optional[str] = None,
    actor_role: Optional[str] = None,
    payload: Optional[Dict[str, Any]] = None,
) -> OrderEvent:
    ev = OrderEvent(
        id=new_id("evt"),
        order_id=order_id,
        event_type=event_type,
        from_status=from_status,
        to_status=to_status,
        actor_id=actor_id,
        actor_role=actor_role,
        payload=payload or {},
        created_at=utcnow(),
    )
    session.add(ev)
    return ev


async def emit_order_event(
    order_id: str,
    event_type: str,
    data: Dict[str, Any],
    store: Optional[RealtimeStore] = None,
) -> Dict[str, Any]:
    event = {
        "event": event_type,
        "order_id": order_id,
        "timestamp": iso_utc(utcnow()),
        "data": data,
    }
    target_store = store or get_store()
    await target_store.publish_order_event(order_id, event)
    return event
