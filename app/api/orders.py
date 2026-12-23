from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, Header, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import and_, select, update
from sqlalchemy.exc import IntegrityError

from app.api.deps import (
    CurrentActor,
    get_current_actor,
    get_current_actor_stream,
    require_roles,
)
from app.config import get_settings
from app.db import as_utc, get_db, iso_utc, utcnow
from app.errors import AppError
from app.models import DispatchOffer, Order, OrderEvent, Restaurant, Rider, new_id
from app.schemas import CreateOrderRequest, OrderStatusUpdateRequest
from app.security import sha256_hex
from app.services.dispatch import get_dispatch_engine
from app.services.geo import compute_eta
from app.services.realtime import emit_order_event, record_order_event, serialize_order
from app.services.store import get_store
from app.services.surge import compute_surge_snapshot
from app.state_machine import (
    OfferStatus,
    OrderStatus,
    PaymentStatus,
    Role,
    TERMINAL_STATUSES,
    ALLOWED_TRANSITIONS,
    allowed_roles_for_transition,
    is_legal_transition,
)

router = APIRouter(prefix="/api/orders", tags=["Orders"])


def _can_view_order(actor: CurrentActor, order: Order) -> bool:
    if actor.role == Role.ADMIN:
        return True
    if actor.role == Role.CUSTOMER and order.customer_id == actor.actor_id:
        return True
    if actor.role == Role.RESTAURANT and order.restaurant_id == actor.actor_id:
        return True
    if actor.role == Role.RIDER and order.rider_id == actor.actor_id:
        return True
    return False


async def _enrich_order(
    session,
    order: Order,
    include_events: bool = False,
) -> Dict[str, Any]:
    store = get_store()
    rider_loc_dict: Optional[Dict[str, Any]] = None
    rider_lat = None
    rider_lng = None
    rider_speed = None

    if order.rider_id:
        loc = await store.get_rider_location(order.rider_id)
        is_online = await store.is_rider_online(order.rider_id)
        if loc is not None:
            rider_lat = loc.lat
            rider_lng = loc.lng
            rider_speed = loc.speed_mps
            rider_loc_dict = {
                "lat": round(loc.lat, 6),
                "lng": round(loc.lng, 6),
                "heading": loc.heading,
                "speed_mps": loc.speed_mps,
                "online": is_online,
                "updated_at": loc.updated_at,
            }
        else:
            rider = await session.get(Rider, order.rider_id)
            if rider and rider.last_lat is not None and rider.last_lng is not None:
                rider_lat = rider.last_lat
                rider_lng = rider.last_lng
                rider_speed = rider.last_speed_mps
                rider_loc_dict = {
                    "lat": round(rider.last_lat, 6),
                    "lng": round(rider.last_lng, 6),
                    "heading": rider.last_heading,
                    "speed_mps": rider.last_speed_mps,
                    "online": is_online,
                    "updated_at": as_utc(rider.last_ping_at).timestamp() if rider.last_ping_at else None,
                }

    eta = compute_eta(
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_mps=rider_speed,
    )

    events_out = None
    if include_events:
        rows = (
            await session.execute(
                select(OrderEvent)
                .where(OrderEvent.order_id == order.id)
                .order_by(OrderEvent.created_at.asc())
            )
        ).scalars().all()
        events_out = [
            {
                "id": e.id,
                "event_type": e.event_type,
                "from_status": e.from_status,
                "to_status": e.to_status,
                "actor_id": e.actor_id,
                "actor_role": e.actor_role,
                "payload": e.payload,
                "created_at": iso_utc(e.created_at),
            }
            for e in rows
        ]

    return serialize_order(order, rider_location=rider_loc_dict, eta=eta, events=events_out)


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: CreateOrderRequest,
    response: Response,
    actor: CurrentActor = Depends(require_roles(Role.CUSTOMER, Role.ADMIN)),
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
) -> Dict[str, Any]:
    """Create a new order idempotently using the Idempotency-Key header."""
    db = get_db()
    settings = get_settings()
    clean_idem_key = idempotency_key.strip() if idempotency_key else None
    if clean_idem_key is not None and len(clean_idem_key) > 128:
        raise AppError(
            "VALIDATION_ERROR",
            "Idempotency-Key header must not exceed 128 characters",
            status_code=422,
        )

    canonical_body = json.dumps(payload.model_dump(mode="json"), sort_keys=True).encode("utf-8")
    idem_hash = sha256_hex(canonical_body) if clean_idem_key else None

    # Fast-path idempotency check
    if clean_idem_key:
        async with db.session() as session:
            existing = (
                await session.execute(
                    select(Order).where(
                        Order.customer_id == actor.actor_id,
                        Order.idempotency_key == clean_idem_key,
                    )
                )
            ).scalar_one_or_none()
            if existing is not None:
                if existing.idempotency_hash != idem_hash:
                    raise AppError(
                        "IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key was already used with a different request payload",
                        status_code=409,
                    )
                response.status_code = status.HTTP_200_OK
                response.headers["X-Idempotent-Replay"] = "true"
                return await _enrich_order(session, existing)

    try:
        async with db.write_tx() as session:
            # Re-check inside write tx for race safety
            if clean_idem_key:
                existing = (
                    await session.execute(
                        select(Order).where(
                            Order.customer_id == actor.actor_id,
                            Order.idempotency_key == clean_idem_key,
                        )
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    if existing.idempotency_hash != idem_hash:
                        raise AppError(
                            "IDEMPOTENCY_KEY_REUSED",
                            "Idempotency-Key was already used with a different request payload",
                            status_code=409,
                        )
                    response.status_code = status.HTTP_200_OK
                    response.headers["X-Idempotent-Replay"] = "true"
                    return await _enrich_order(session, existing)

            restaurant = await session.get(Restaurant, payload.restaurant_id)
            if restaurant is None:
                raise AppError(
                    "RESTAURANT_NOT_FOUND",
                    f"Restaurant '{payload.restaurant_id}' does not exist",
                    status_code=404,
                )

            normalized_items: List[Dict[str, Any]] = []
            subtotal = 0.0
            for item in payload.items:
                line_total = round(item.quantity * item.unit_price, 2)
                subtotal += line_total
                normalized_items.append(
                    {
                        "name": item.name,
                        "quantity": item.quantity,
                        "unit_price": round(item.unit_price, 2),
                        "line_total": line_total,
                    }
                )
            subtotal = round(subtotal, 2)

            surge = await compute_surge_snapshot(session, use_cache=True)
            surge_mult = surge["multiplier"] if payload.apply_delivery_fee else 1.0
            delivery_fee = (
                round(settings.base_delivery_fee * surge_mult, 2)
                if payload.apply_delivery_fee
                else 0.0
            )
            total = round(subtotal + delivery_fee, 2)

            dropoff_lat, dropoff_lng = payload.resolve_dropoff(restaurant.lat, restaurant.lng)
            now = utcnow()
            eta = compute_eta(
                status=OrderStatus.PLACED.value,
                pickup_lat=restaurant.lat,
                pickup_lng=restaurant.lng,
                dropoff_lat=dropoff_lat,
                dropoff_lng=dropoff_lng,
                prep_remaining_seconds=int(restaurant.avg_prep_minutes * 60),
                now=now,
            )

            order = Order(
                id=new_id("ord"),
                customer_id=actor.actor_id,
                restaurant_id=restaurant.id,
                idempotency_key=clean_idem_key,
                idempotency_hash=idem_hash,
                status=OrderStatus.PLACED.value,
                payment_status=PaymentStatus.PENDING.value,
                items=normalized_items,
                subtotal=subtotal,
                delivery_fee=delivery_fee,
                surge_multiplier=surge_mult,
                total=total,
                pickup_lat=restaurant.lat,
                pickup_lng=restaurant.lng,
                dropoff_lat=dropoff_lat,
                dropoff_lng=dropoff_lng,
                notes=payload.notes,
                eta_seconds=eta["eta_seconds"],
                created_at=now,
                updated_at=now,
            )
            session.add(order)
            await session.flush()
            await record_order_event(
                session,
                order_id=order.id,
                event_type="order.placed",
                from_status=None,
                to_status=OrderStatus.PLACED.value,
                actor_id=actor.actor_id,
                actor_role=actor.role.value,
                payload={"total": total, "surge_multiplier": surge_mult},
            )
            serialized = serialize_order(order, eta=eta)
    except IntegrityError:
        # Concurrent duplicate request lost the unique constraint race — return original order!
        if clean_idem_key:
            async with db.session() as session:
                existing = (
                    await session.execute(
                        select(Order).where(
                            Order.customer_id == actor.actor_id,
                            Order.idempotency_key == clean_idem_key,
                        )
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    if existing.idempotency_hash != idem_hash:
                        raise AppError(
                            "IDEMPOTENCY_KEY_REUSED",
                            "Idempotency-Key was already used with a different request payload",
                            status_code=409,
                        )
                    response.status_code = status.HTTP_200_OK
                    response.headers["X-Idempotent-Replay"] = "true"
                    return await _enrich_order(session, existing)
        raise

    await emit_order_event(
        serialized["id"],
        "status.changed",
        {"status": OrderStatus.PLACED.value, "total": serialized["total"]},
    )
    return serialized


@router.get("")
async def list_orders(
    status_filter: Optional[OrderStatus] = Query(default=None, alias="status"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    db = get_db()
    async with db.session() as session:
        stmt = select(Order).order_by(Order.created_at.desc())
        if actor.role == Role.CUSTOMER:
            stmt = stmt.where(Order.customer_id == actor.actor_id)
        elif actor.role == Role.RESTAURANT:
            stmt = stmt.where(Order.restaurant_id == actor.actor_id)
        elif actor.role == Role.RIDER:
            stmt = stmt.where(Order.rider_id == actor.actor_id)
        if status_filter is not None:
            stmt = stmt.where(Order.status == status_filter.value)
        stmt = stmt.limit(limit).offset(offset)
        orders = (await session.execute(stmt)).scalars().all()
        items = [await _enrich_order(session, o) for o in orders]
    return {"orders": items, "count": len(items), "limit": limit, "offset": offset}


@router.get("/{order_id}")
async def get_order(
    order_id: str,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    db = get_db()
    async with db.session() as session:
        order = await session.get(Order, order_id)
        if order is None:
            raise AppError("ORDER_NOT_FOUND", "Order not found", status_code=404)
        if not _can_view_order(actor, order):
            raise AppError("FORBIDDEN", "You do not have access to this order", status_code=403)
        return await _enrich_order(session, order, include_events=True)


@router.post("/{order_id}/status")
async def update_order_status(
    order_id: str,
    payload: OrderStatusUpdateRequest,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    """Transition an order strictly following the legal state machine and role guards."""
    db = get_db()
    target = payload.status
    enqueue_dispatch_after_commit = False

    async with db.write_tx() as session:
        order = await session.get(Order, order_id)
        if order is None:
            raise AppError("ORDER_NOT_FOUND", "Order not found", status_code=404)

        current = OrderStatus(order.status)

        # Idempotent no-op rejection / strict state machine check
        if not is_legal_transition(current, target):
            raise AppError(
                "INVALID_STATE_TRANSITION",
                f"Cannot transition order from {current.value} to {target.value}",
                status_code=409,
                details={
                    "current_status": current.value,
                    "target_status": target.value,
                    "allowed": sorted(s.value for s in ALLOWED_TRANSITIONS[current]),
                },
            )

        # RBAC check for the transition
        allowed_roles = allowed_roles_for_transition(current, target)
        if actor.role not in allowed_roles:
            raise AppError(
                "FORBIDDEN",
                f"Role '{actor.role.value}' cannot transition order from {current.value} to {target.value}",
                status_code=403,
                details={"allowed_roles": sorted(r.value for r in allowed_roles)},
            )

        # Resource ownership check
        if actor.role == Role.CUSTOMER and order.customer_id != actor.actor_id:
            raise AppError("FORBIDDEN", "You can only cancel your own orders", status_code=403)
        if actor.role == Role.RESTAURANT and order.restaurant_id != actor.actor_id:
            raise AppError("FORBIDDEN", "Order belongs to another restaurant", status_code=403)
        if actor.role == Role.RIDER and order.rider_id != actor.actor_id:
            raise AppError("FORBIDDEN", "Only the assigned rider can perform this transition", status_code=403)

        # M6: Restaurant may ONLY accept AFTER payment webhook succeeds!
        if current == OrderStatus.PLACED and target == OrderStatus.ACCEPTED:
            if order.payment_status != PaymentStatus.PAID.value:
                raise AppError(
                    "PAYMENT_REQUIRED",
                    "Order cannot be accepted until payment succeeds",
                    status_code=409,
                    details={"payment_status": order.payment_status},
                )

        if current == OrderStatus.READY and target == OrderStatus.PICKED_UP:
            if not order.rider_id:
                raise AppError(
                    "RIDER_NOT_ASSIGNED",
                    "Order cannot be picked up without an assigned rider",
                    status_code=409,
                )

        now = utcnow()
        updates: Dict[str, Any] = {"status": target.value, "updated_at": now}
        if target == OrderStatus.ACCEPTED:
            updates["accepted_at"] = now
        elif target == OrderStatus.READY:
            updates["ready_at"] = now
            enqueue_dispatch_after_commit = True
        elif target == OrderStatus.PICKED_UP:
            updates["picked_up_at"] = now
        elif target == OrderStatus.DELIVERED:
            updates["delivered_at"] = now
            updates["eta_seconds"] = 0
        elif target == OrderStatus.CANCELLED:
            updates["cancelled_at"] = now
            updates["eta_seconds"] = 0
            updates["cancellation_reason"] = payload.reason

        # Atomic conditional UPDATE prevents concurrent illegal double-transitions
        res = await session.execute(
            update(Order)
            .where(and_(Order.id == order_id, Order.status == current.value))
            .values(**updates)
        )
        if res.rowcount != 1:
            raise AppError(
                "CONCURRENT_STATE_CHANGE",
                "Order status changed concurrently; please refresh and retry",
                status_code=409,
            )

        # Free rider load atomically on DELIVERED or CANCELLED (if assigned)
        if target in (OrderStatus.DELIVERED, OrderStatus.CANCELLED) and order.rider_id:
            await session.execute(
                update(Rider)
                .where(and_(Rider.id == order.rider_id, Rider.active_load > 0))
                .values(active_load=Rider.active_load - 1)
            )

        # Cancel any pending dispatch offers when order is cancelled
        if target == OrderStatus.CANCELLED:
            await session.execute(
                update(DispatchOffer)
                .where(
                    DispatchOffer.order_id == order_id,
                    DispatchOffer.status == OfferStatus.PENDING.value,
                )
                .values(status=OfferStatus.CANCELLED.value, responded_at=now)
            )

        await record_order_event(
            session,
            order_id=order_id,
            event_type="status.changed",
            from_status=current.value,
            to_status=target.value,
            actor_id=actor.actor_id,
            actor_role=actor.role.value,
            payload={"reason": payload.reason} if payload.reason else {},
        )

        # Refresh ORM object for enriched serialization
        await session.refresh(order)
        serialized = await _enrich_order(session, order)

    # IMPORTANT: Async dispatch is ALWAYS triggered via the queue AFTER committing READY,
    # NEVER synchronously inside the HTTP request!
    if enqueue_dispatch_after_commit:
        await get_dispatch_engine().enqueue_order(order_id, reason="order_ready")

    await emit_order_event(
        order_id,
        "status.changed",
        {
            "from_status": current.value,
            "status": target.value,
            "rider_id": serialized["rider_id"],
            "eta_seconds": serialized["eta_seconds"],
            "eta_minutes": serialized["eta_minutes"],
            "estimated_arrival_at": serialized["estimated_arrival_at"],
        },
    )
    return serialized


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    actor: CurrentActor = Depends(get_current_actor_stream),
) -> StreamingResponse:
    """Server-Sent Events (SSE) live order tracking stream.

    Supports either `Authorization: Bearer <token>` header or `?token=<jwt>` query param.
    Immediately sends an initial `snapshot` event, then pushes live status, dispatch,
    rider location, and ETA updates until terminal state or disconnect.
    """
    db = get_db()
    async with db.session() as session:
        order = await session.get(Order, order_id)
        if order is None:
            raise AppError("ORDER_NOT_FOUND", "Order not found", status_code=404)
        if not _can_view_order(actor, order):
            raise AppError("FORBIDDEN", "You do not have access to track this order", status_code=403)
        initial_snapshot = await _enrich_order(session, order)

    store = get_store()

    async def event_stream():
        # Emit initial snapshot immediately
        snapshot_envelope = {
            "event": "snapshot",
            "order_id": order_id,
            "timestamp": iso_utc(utcnow()),
            "data": initial_snapshot,
        }
        yield f"event: snapshot\ndata: {json.dumps(snapshot_envelope)}\n\n"

        if OrderStatus(initial_snapshot["status"]) in TERMINAL_STATUSES:
            return

        async for msg in store.subscribe_order_events(order_id, keepalive_seconds=15.0):
            if await request.is_disconnected():
                break
            if msg is None:
                yield ": keepalive\n\n"
                continue
            ev_name = msg.get("event", "update")
            yield f"event: {ev_name}\ndata: {json.dumps(msg)}\n\n"
            if ev_name == "status.changed":
                new_status = (msg.get("data") or {}).get("status")
                if new_status in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
                    break

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
