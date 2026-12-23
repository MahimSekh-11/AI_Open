from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.db import as_utc, iso_utc, utcnow
from app.models import DispatchOffer, Order, OrderEvent, Rider
from app.services.geo import compute_eta, haversine_km
from app.services.store import RealtimeStore, get_store
from app.state_machine import OfferStatus, OrderStatus

logger = logging.getLogger("tomato.ai_support")


TOOL_DEFINITIONS: List[Dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "get_order_status",
            "description": "Retrieve authoritative order status, payment status, timestamps, and total directly from the database.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_rider_and_eta",
            "description": "Retrieve the assigned rider's real-time online state, distance remaining, and live ETA.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_dispatch_history",
            "description": "Retrieve dispatch offer attempts, expirations, declines, and queue wait duration for the order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "classify_delay_reason",
            "description": "Classify why an order is delayed (or ON_TIME) for operations triage using real timestamps, dispatch attempts, and rider telemetry.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
]


class SupportTools:
    """Authoritative read-only tools bound to real database & hot GEO state."""

    def __init__(self, session: AsyncSession, store: RealtimeStore | None = None) -> None:
        self.session = session
        self.store = store or get_store()

    async def get_order_status(self, order_id: str) -> Dict[str, Any]:
        order = await self.session.get(Order, order_id)
        if order is None:
            return {"found": False, "order_id": order_id}
        now = utcnow()
        age_minutes = round((now - as_utc(order.created_at)).total_seconds() / 60.0, 1)
        return {
            "found": True,
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "payment_ref": order.payment_ref,
            "items": order.items,
            "subtotal": round(float(order.subtotal), 2),
            "delivery_fee": round(float(order.delivery_fee), 2),
            "surge_multiplier": round(float(order.surge_multiplier), 2),
            "total": round(float(order.total), 2),
            "rider_id": order.rider_id,
            "batch_id": order.batch_id,
            "dispatch_attempts": order.dispatch_attempts,
            "age_minutes": age_minutes,
            "created_at": iso_utc(order.created_at),
            "paid_at": iso_utc(order.paid_at),
            "accepted_at": iso_utc(order.accepted_at),
            "ready_at": iso_utc(order.ready_at),
            "assigned_at": iso_utc(order.assigned_at),
            "picked_up_at": iso_utc(order.picked_up_at),
            "delivered_at": iso_utc(order.delivered_at),
            "cancelled_at": iso_utc(order.cancelled_at),
            "cancellation_reason": order.cancellation_reason,
        }

    async def get_rider_and_eta(self, order_id: str) -> Dict[str, Any]:
        order = await self.session.get(Order, order_id)
        if order is None:
            return {"found": False}

        rider_lat = None
        rider_lng = None
        rider_speed = None
        rider_online = False
        seconds_since_ping = None

        if order.rider_id:
            rider = await self.session.get(Rider, order.rider_id)
            loc = await self.store.get_rider_location(order.rider_id)
            rider_online = await self.store.is_rider_online(order.rider_id)
            if loc is not None:
                rider_lat = loc.lat
                rider_lng = loc.lng
                rider_speed = loc.speed_mps
                seconds_since_ping = max(0, round(utcnow().timestamp() - loc.updated_at, 1))
            elif rider is not None:
                rider_lat = rider.last_lat
                rider_lng = rider.last_lng
                rider_speed = rider.last_speed_mps
                if rider.last_ping_at:
                    seconds_since_ping = max(
                        0, round((utcnow() - as_utc(rider.last_ping_at)).total_seconds(), 1)
                    )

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
        return {
            "found": True,
            "rider_assigned": order.rider_id is not None,
            "rider_id": order.rider_id,
            "rider_online": rider_online,
            "seconds_since_last_ping": seconds_since_ping,
            "rider_location": (
                {"lat": round(rider_lat, 6), "lng": round(rider_lng, 6)}
                if rider_lat is not None and rider_lng is not None
                else None
            ),
            "eta_seconds": eta["eta_seconds"],
            "eta_minutes": eta["eta_minutes"],
            "distance_remaining_km": eta["distance_remaining_km"],
            "estimated_arrival_at": eta["estimated_arrival_at"],
            "phase": eta["phase"],
            "speed_mps": eta["speed_mps"],
        }

    async def get_dispatch_history(self, order_id: str) -> Dict[str, Any]:
        order = await self.session.get(Order, order_id)
        if order is None:
            return {"found": False}

        offers = (
            await self.session.execute(
                select(DispatchOffer)
                .where(DispatchOffer.order_id == order_id)
                .order_by(DispatchOffer.created_at.asc())
            )
        ).scalars().all()

        counts: Dict[str, int] = {}
        for o in offers:
            counts[o.status] = counts.get(o.status, 0) + 1

        wait_seconds = 0.0
        if order.ready_at is not None:
            end_dt = as_utc(order.assigned_at) or utcnow()
            wait_seconds = max(0.0, (end_dt - as_utc(order.ready_at)).total_seconds())

        nearby = await self.store.find_nearby_riders(
            order.pickup_lat, order.pickup_lng, radius_km=10.0, limit=25
        )

        return {
            "found": True,
            "total_offers": len(offers),
            "status_counts": counts,
            "expired_offers": counts.get(OfferStatus.EXPIRED.value, 0),
            "declined_offers": counts.get(OfferStatus.DECLINED.value, 0),
            "pending_offers": counts.get(OfferStatus.PENDING.value, 0),
            "accepted_offers": counts.get(OfferStatus.ACCEPTED.value, 0),
            "dispatch_wait_seconds": round(wait_seconds, 1),
            "nearby_online_riders_10km": len(nearby),
        }

    async def get_order_timeline(self, order_id: str) -> Dict[str, Any]:
        events = (
            await self.session.execute(
                select(OrderEvent)
                .where(OrderEvent.order_id == order_id)
                .order_by(OrderEvent.created_at.asc())
            )
        ).scalars().all()
        return {
            "count": len(events),
            "events": [
                {
                    "event_type": e.event_type,
                    "from_status": e.from_status,
                    "to_status": e.to_status,
                    "timestamp": iso_utc(e.created_at),
                }
                for e in events[-12:]
            ],
        }

    async def classify_delay_reason(self, order_id: str) -> Dict[str, Any]:
        settings = get_settings()
        status_info = await self.get_order_status(order_id)
        if not status_info.get("found"):
            return {"code": "ORDER_NOT_FOUND", "label": "Order Not Found", "confidence": 1.0, "evidence": []}

        rider_info = await self.get_rider_and_eta(order_id)
        dispatch_info = await self.get_dispatch_history(order_id)
        now = utcnow()
        order = await self.session.get(Order, order_id)
        st = OrderStatus(order.status)

        if st == OrderStatus.DELIVERED:
            return {
                "code": "ON_TIME",
                "label": "Delivered",
                "is_delayed": False,
                "confidence": 1.0,
                "evidence": [f"Order was delivered at {iso_utc(order.delivered_at)}."],
            }

        if st == OrderStatus.CANCELLED:
            return {
                "code": "CANCELLED",
                "label": "Order Cancelled",
                "is_delayed": False,
                "confidence": 1.0,
                "evidence": [
                    f"Order was cancelled at {iso_utc(order.cancelled_at)}."
                    + (f" Reason: {order.cancellation_reason}" if order.cancellation_reason else "")
                ],
            }

        if st == OrderStatus.PLACED:
            if order.payment_status != "PAID":
                return {
                    "code": "AWAITING_PAYMENT",
                    "label": "Awaiting Payment Confirmation",
                    "is_delayed": status_info["age_minutes"] > 3.0,
                    "confidence": 0.98,
                    "evidence": [
                        f"Order status is PLACED and payment_status is {order.payment_status}.",
                        "Restaurant cannot accept the order until payment webhook succeeds.",
                    ],
                }
            if status_info["age_minutes"] > 5.0:
                return {
                    "code": "RESTAURANT_CONFIRMATION_DELAY",
                    "label": "Restaurant Confirmation Delay",
                    "is_delayed": True,
                    "confidence": 0.90,
                    "evidence": [
                        f"Payment succeeded, but restaurant has not accepted after {status_info['age_minutes']} min."
                    ],
                }
            return {
                "code": "ON_TIME",
                "label": "On Time — Awaiting Restaurant Acceptance",
                "is_delayed": False,
                "confidence": 0.92,
                "evidence": [f"Order placed {status_info['age_minutes']} min ago; payment is {order.payment_status}."],
            }

        if st == OrderStatus.ACCEPTED:
            prep_elapsed_min = (now - as_utc(order.accepted_at or order.created_at)).total_seconds() / 60.0
            if prep_elapsed_min > settings.prep_sla_minutes:
                return {
                    "code": "KITCHEN_PREP_DELAY",
                    "label": "Kitchen Preparation Delay",
                    "is_delayed": True,
                    "confidence": 0.94,
                    "evidence": [
                        f"Order has been in ACCEPTED (preparing) for {prep_elapsed_min:.1f} min, exceeding the {settings.prep_sla_minutes:.0f} min prep SLA."
                    ],
                }
            return {
                "code": "ON_TIME",
                "label": "Preparing On Time",
                "is_delayed": False,
                "confidence": 0.93,
                "evidence": [
                    f"Restaurant accepted the order {prep_elapsed_min:.1f} min ago (within {settings.prep_sla_minutes:.0f} min SLA)."
                ],
            }

        if st == OrderStatus.READY:
            if not order.rider_id:
                wait_s = dispatch_info["dispatch_wait_seconds"]
                expired = dispatch_info["expired_offers"]
                declined = dispatch_info["declined_offers"]
                nearby_cnt = dispatch_info["nearby_online_riders_10km"]

                if nearby_cnt == 0 and wait_s >= 15.0:
                    return {
                        "code": "NO_RIDERS_AVAILABLE",
                        "label": "No Riders Available Nearby",
                        "is_delayed": True,
                        "confidence": 0.95,
                        "evidence": [
                            f"Order has waited {wait_s:.0f}s in READY with 0 online riders within 10 km.",
                            f"Dispatch attempts so far: {dispatch_info['total_offers']}.",
                        ],
                    }
                if expired >= 1 or declined >= 1:
                    return {
                        "code": "DISPATCH_OFFER_TIMEOUT",
                        "label": "Dispatch Offer Timeout / Re-assignment",
                        "is_delayed": True,
                        "confidence": 0.93,
                        "evidence": [
                            f"{expired} offer(s) expired and {declined} offer(s) declined while waiting {wait_s:.0f}s for a rider.",
                            f"Nearby online riders within 10 km: {nearby_cnt}.",
                        ],
                    }
                if wait_s > settings.dispatch_wait_sla_seconds:
                    return {
                        "code": "NO_RIDERS_AVAILABLE",
                        "label": "Extended Dispatch Wait",
                        "is_delayed": True,
                        "confidence": 0.85,
                        "evidence": [
                            f"Order has been READY for {wait_s:.0f}s without rider acceptance (SLA {settings.dispatch_wait_sla_seconds:.0f}s)."
                        ],
                    }
                return {
                    "code": "ON_TIME",
                    "label": "Matching Nearest Rider",
                    "is_delayed": False,
                    "confidence": 0.90,
                    "evidence": [
                        f"Order became READY {wait_s:.0f}s ago; dispatch queue has {dispatch_info['pending_offers']} active offer(s)."
                    ],
                }
            else:
                # Rider is assigned, heading to restaurant for pickup
                if not rider_info["rider_online"]:
                    return {
                        "code": "RIDER_OFFLINE",
                        "label": "Assigned Rider Went Offline",
                        "is_delayed": True,
                        "confidence": 0.96,
                        "evidence": [
                            f"Assigned rider {order.rider_id} has not sent a location ping in {rider_info['seconds_since_last_ping']}s (> {settings.rider_offline_seconds}s threshold)."
                        ],
                    }
                wait_pickup_s = (now - as_utc(order.assigned_at or order.ready_at)).total_seconds()
                if wait_pickup_s > 600:
                    return {
                        "code": "RIDER_PICKUP_DELAY",
                        "label": "Rider Delayed En Route to Pickup",
                        "is_delayed": True,
                        "confidence": 0.86,
                        "evidence": [
                            f"Rider {order.rider_id} was assigned {wait_pickup_s / 60.0:.1f} min ago and has not picked up yet."
                        ],
                    }
                return {
                    "code": "ON_TIME",
                    "label": "Rider En Route to Pickup",
                    "is_delayed": False,
                    "confidence": 0.91,
                    "evidence": [
                        f"Rider {order.rider_id} is online and heading to the restaurant. ETA is {rider_info['eta_minutes']} min."
                    ],
                }

        # PICKED_UP
        if not rider_info["rider_online"]:
            return {
                "code": "RIDER_OFFLINE",
                "label": "Assigned Rider Signal Lost",
                "is_delayed": True,
                "confidence": 0.96,
                "evidence": [
                    f"Order is PICKED_UP, but rider {order.rider_id} has been silent for {rider_info['seconds_since_last_ping']}s (> {settings.rider_offline_seconds}s)."
                ],
            }
        speed = rider_info.get("speed_mps") or settings.transit_speed_baseline_mps
        if speed < 3.0 and rider_info["distance_remaining_km"] > 0.3:
            return {
                "code": "TRAFFIC_OR_SLOW_TRANSIT",
                "label": "Slow Transit / Possible Traffic",
                "is_delayed": True,
                "confidence": 0.84,
                "evidence": [
                    f"Rider speed is {speed:.1f} m/s ({speed * 3.6:.1f} km/h) with {rider_info['distance_remaining_km']} km remaining.",
                    f"Updated ETA is {rider_info['eta_minutes']} min.",
                ],
            }
        return {
            "code": "ON_TIME",
            "label": "Out for Delivery — On Time",
            "is_delayed": False,
            "confidence": 0.94,
            "evidence": [
                f"Rider {order.rider_id} is online, {rider_info['distance_remaining_km']} km away, ETA {rider_info['eta_minutes']} min."
            ],
        }

    async def execute(self, name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        order_id = str(arguments.get("order_id", ""))
        if name == "get_order_status":
            return await self.get_order_status(order_id)
        if name == "get_rider_and_eta":
            return await self.get_rider_and_eta(order_id)
        if name == "get_dispatch_history":
            return await self.get_dispatch_history(order_id)
        if name == "get_order_timeline":
            return await self.get_order_timeline(order_id)
        if name == "classify_delay_reason":
            return await self.classify_delay_reason(order_id)
        return {"error": f"Unknown tool: {name}"}


def _synthesize_grounded_answer(
    question: str,
    status_info: Dict[str, Any],
    rider_info: Dict[str, Any],
    dispatch_info: Dict[str, Any],
    delay: Dict[str, Any],
) -> str:
    """Compose a question-specific, strictly grounded answer directly from tool outputs."""
    q = question.lower()
    st = status_info["status"]
    oid = status_info["order_id"]
    eta_min = rider_info.get("eta_minutes")
    eta_at = rider_info.get("estimated_arrival_at")
    dist_km = rider_info.get("distance_remaining_km")
    rider_id = status_info.get("rider_id")
    online = rider_info.get("rider_online", False)
    loc = rider_info.get("rider_location")
    pay_status = status_info.get("payment_status", "PENDING")
    pay_ref = status_info.get("payment_ref")
    paid_at = status_info.get("paid_at")
    total = status_info.get("total")
    subtotal = status_info.get("subtotal")
    delivery_fee = status_info.get("delivery_fee")
    surge_mult = status_info.get("surge_multiplier", 1.0)
    items = status_info.get("items") or []

    # Intent detection (supports multi-intent questions cleanly)
    asks_payment = any(w in q for w in ("pay", "paid", "payment", "charge", "webhook", "receipt", "refund", "transaction"))
    asks_bill = any(w in q for w in ("total", "price", "cost", "bill", "amount", "how much", "item", "food", "dish", "ordered", "menu"))
    asks_rider = any(w in q for w in ("rider", "driver", "partner", "who", "gps", "coord", "online", "offline", "ping", "batch"))
    asks_eta = any(w in q for w in ("eta", "when", "how long", "arrive", "arrival", "time left", "minutes", "deliver at"))
    asks_delay = any(w in q for w in ("late", "delay", "why", "slow", "taking long", "wait", "stuck", "issue", "problem"))
    asks_dispatch = any(w in q for w in ("dispatch", "offer", "attempt", "assign", "expire", "decline", "queue", "nearby"))
    asks_timeline = any(w in q for w in ("timeline", "history", "event", "step", "log", "happened"))
    asks_cancel = any(w in q for w in ("cancel",))
    asks_where = any(w in q for w in ("where", "status", "track", "state", "progress", "update"))

    has_specific_intent = any(
        (asks_payment, asks_bill, asks_rider, asks_eta, asks_delay, asks_dispatch, asks_timeline, asks_cancel, asks_where)
    )
    if not has_specific_intent:
        asks_where = True

    parts: List[str] = []

    # Payment intent
    if asks_payment:
        if pay_status == "PAID":
            ref_txt = f" (ref: {pay_ref})" if pay_ref else ""
            time_txt = f" at {paid_at}" if paid_at else ""
            parts.append(
                f"Yes — payment for order {oid} succeeded (payment_status: PAID){ref_txt}{time_txt} "
                f"for ₹{total:.2f}. Current order status is {st}."
            )
        else:
            parts.append(
                f"Payment for order {oid} has NOT succeeded yet (payment_status: {pay_status}, "
                f"amount due: ₹{total:.2f}). Current order status is {st}."
            )

    # Bill / items intent
    if asks_bill:
        if items:
            items_txt = ", ".join(f"{it.get('quantity', 1)}× {it.get('name', 'Item')}" for it in items)
            parts.append(
                f"Order {oid} ({st}) includes: {items_txt}. "
                f"Subtotal: ₹{subtotal:.2f}, delivery fee: ₹{delivery_fee:.2f} "
                f"(surge {surge_mult}×), total: ₹{total:.2f}."
            )
        else:
            parts.append(f"Order {oid} ({st}) has total ₹{total:.2f}.")

    # Cancel intent
    if asks_cancel:
        if st == OrderStatus.CANCELLED.value:
            reason = f" Reason: {status_info['cancellation_reason']}." if status_info.get("cancellation_reason") else ""
            parts.append(f"Order {oid} is already CANCELLED (at {status_info.get('cancelled_at')}).{reason}")
        elif st in (OrderStatus.PLACED.value, OrderStatus.ACCEPTED.value):
            parts.append(
                f"Order {oid} is currently {st} and is eligible for cancellation via "
                f"POST /api/orders/{oid}/status with status=CANCELLED."
            )
        else:
            parts.append(
                f"Order {oid} is currently {st} and cannot be cancelled by a customer "
                f"(only PLACED or ACCEPTED orders may be cancelled by customers)."
            )

    # Where / Status intent
    if asks_where and not (asks_payment and len(parts) > 0 and not any(w in q for w in ("where", "track", "progress"))):
        if st == OrderStatus.DELIVERED.value:
            parts.append(f"Order {oid} has been DELIVERED (at {status_info.get('delivered_at')}).")
        elif st == OrderStatus.CANCELLED.value:
            reason = f" Reason: {status_info['cancellation_reason']}." if status_info.get("cancellation_reason") else ""
            parts.append(f"Order {oid} has status CANCELLED (at {status_info.get('cancelled_at')}).{reason}")
        elif st == OrderStatus.PLACED.value:
            next_step = (
                "The restaurant will accept it once payment succeeds."
                if pay_status != "PAID"
                else "Waiting for the restaurant to confirm and accept your order."
            )
            parts.append(f"Your order ({oid}) is currently PLACED (payment_status: {pay_status}). {next_step}")
        elif st == OrderStatus.ACCEPTED.value:
            parts.append(
                f"Your order ({oid}) is ACCEPTED — the restaurant is preparing your food "
                f"(placed {status_info['age_minutes']} min ago)."
            )
            if eta_min is not None and not asks_eta:
                parts.append(f"Estimated ETA is about {eta_min} minutes.")
        elif st == OrderStatus.READY.value:
            if not rider_id:
                parts.append(
                    f"Your order ({oid}) is READY and we are assigning a rider "
                    f"({dispatch_info['dispatch_wait_seconds']:.0f}s elapsed, "
                    f"{dispatch_info['total_offers']} offer attempt(s), "
                    f"{dispatch_info['nearby_online_riders_10km']} online rider(s) within 10 km)."
                )
            else:
                state_word = "online and en route to pick up" if online else "currently offline (no recent GPS ping)"
                parts.append(
                    f"Your order ({oid}) is READY. Rider {rider_id} is {state_word}, "
                    f"{dist_km} km remaining, ETA {eta_min} minutes."
                )
        elif st == OrderStatus.PICKED_UP.value:
            state_word = "online and heading to you" if online else "currently offline (signal lost)"
            parts.append(
                f"Your order ({oid}) is PICKED_UP. Rider {rider_id} is {state_word}, "
                f"{dist_km} km away, ETA {eta_min} minutes."
            )

    # Rider / GPS intent
    if asks_rider:
        if not rider_id:
            parts.append(
                f"No rider is assigned yet to order {oid} (status: {st}). "
                f"Nearby online riders within 10 km: {dispatch_info['nearby_online_riders_10km']}."
            )
        else:
            online_txt = "online" if online else "offline"
            ping_txt = (
                f"last ping {rider_info['seconds_since_last_ping']}s ago"
                if rider_info.get("seconds_since_last_ping") is not None
                else "no GPS ping recorded"
            )
            loc_txt = f" at ({loc['lat']}, {loc['lng']})" if loc else ""
            batch_txt = f" (batched route: {status_info['batch_id']})" if status_info.get("batch_id") else ""
            parts.append(
                f"Assigned rider for order {oid} ({st}) is {rider_id} — {online_txt} ({ping_txt}){loc_txt}{batch_txt}."
            )

    # ETA intent
    if asks_eta:
        if st == OrderStatus.DELIVERED.value:
            parts.append(f"Order {oid} is already DELIVERED — it arrived at {status_info.get('delivered_at')}.")
        elif st == OrderStatus.CANCELLED.value:
            parts.append(f"Order {oid} is CANCELLED, so there is no active ETA.")
        else:
            eta_str = f" (est. arrival: {eta_at})" if eta_at else ""
            parts.append(
                f"Current ETA for order {oid} ({st}, phase: {rider_info.get('phase')}) is "
                f"{eta_min} minutes with {dist_km} km remaining{eta_str}."
            )

    # Dispatch / Offer history intent
    if asks_dispatch:
        parts.append(
            f"Dispatch log for order {oid} ({st}): {dispatch_info['total_offers']} total offer(s) "
            f"({dispatch_info['accepted_offers']} accepted, {dispatch_info['expired_offers']} expired, "
            f"{dispatch_info['declined_offers']} declined, {dispatch_info['pending_offers']} pending); "
            f"wait time {dispatch_info['dispatch_wait_seconds']:.0f}s; "
            f"{dispatch_info['nearby_online_riders_10km']} online rider(s) within 10 km."
        )

    # Timeline intent
    if asks_timeline:
        milestones = []
        for label, key in (
            ("PLACED", "created_at"),
            ("PAID", "paid_at"),
            ("ACCEPTED", "accepted_at"),
            ("READY", "ready_at"),
            ("ASSIGNED", "assigned_at"),
            ("PICKED_UP", "picked_up_at"),
            ("DELIVERED", "delivered_at"),
            ("CANCELLED", "cancelled_at"),
        ):
            val = status_info.get(key)
            if val:
                milestones.append(f"{label} @ {val}")
        parts.append(f"Timeline for order {oid} ({st}): " + " → ".join(milestones) + ".")

    # Delay intent (always answer explicitly when asked, or surface alert if actually delayed)
    if asks_delay or delay.get("is_delayed"):
        evidence_text = " ".join(delay.get("evidence", []))
        if st == OrderStatus.DELIVERED.value and not delay.get("is_delayed"):
            parts.append(
                f"Order {oid} is DELIVERED and shows no active delay ({delay['code']}). {evidence_text}".strip()
            )
        elif delay.get("is_delayed"):
            parts.append(
                f"Delay detected: {delay['label']} ({delay['code']}, confidence {int(delay.get('confidence', 0)*100)}%). "
                f"{evidence_text}".strip()
            )
        else:
            parts.append(
                f"No delay detected for order {oid} ({st}) — {delay['label']} ({delay['code']}). "
                f"{evidence_text}".strip()
            )

    # Safety fallback: guarantee exact status is present verbatim in response
    final = " ".join(p for p in parts if p).strip()
    if st not in final.upper():
        final = f"Order {oid} is currently {st}. {final}".strip()
    return final


async def _try_openai_tool_loop(
    question: str,
    order_id: str,
    tools: SupportTools,
    tool_trace: List[Dict[str, Any]],
) -> Optional[str]:
    settings = get_settings()
    if not settings.openai_api_key:
        return None

    system_prompt = (
        "You are Tomato Live's order support assistant. "
        "You MUST call the provided tools before answering. "
        "ONLY report statuses, payment states, ETAs, rider online states, and delay reasons "
        "that appear verbatim in the tool outputs. NEVER invent or guess a status or ETA."
    )
    messages: List[Dict[str, Any]] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": f"Order ID: {order_id}\nQuestion: {question}"},
    ]

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            for _ in range(4):
                resp = await client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {settings.openai_api_key}"},
                    json={
                        "model": settings.openai_model,
                        "messages": messages,
                        "tools": TOOL_DEFINITIONS,
                        "tool_choice": "auto",
                        "temperature": 0.0,
                    },
                )
                if resp.status_code != 200:
                    logger.warning("OpenAI API returned %s: %s", resp.status_code, resp.text[:200])
                    return None
                data = resp.json()
                msg = data["choices"][0]["message"]
                calls = msg.get("tool_calls") or []
                if not calls:
                    return (msg.get("content") or "").strip() or None

                messages.append(msg)
                for tc in calls:
                    fn_name = tc["function"]["name"]
                    fn_args = json.loads(tc["function"].get("arguments") or "{}")
                    # Pin order_id to prevent cross-order prompt injection
                    fn_args["order_id"] = order_id
                    result = await tools.execute(fn_name, fn_args)
                    tool_trace.append({"tool": fn_name, "arguments": fn_args, "result": result})
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc["id"],
                            "content": json.dumps(result),
                        }
                    )
    except Exception as exc:
        logger.warning("OpenAI tool-calling fallback triggered: %s", exc)
    return None


async def answer_support_question(
    session: AsyncSession,
    order: Order,
    question: str,
    store: RealtimeStore | None = None,
) -> Dict[str, Any]:
    """Answer a customer/ops question strictly grounded via tool calls."""
    tools = SupportTools(session, store=store)
    tool_trace: List[Dict[str, Any]] = []
    provider = "deterministic-tools"

    # Try external LLM tool-calling if configured
    llm_answer = await _try_openai_tool_loop(question, order.id, tools, tool_trace)
    if llm_answer:
        provider = "openai"

    # Always ensure core grounding tools have executed (also serves zero-key mode & verification)
    called_names = {entry["tool"] for entry in tool_trace}

    async def ensure_tool(name: str) -> Dict[str, Any]:
        for entry in tool_trace:
            if entry["tool"] == name:
                return entry["result"]
        args = {"order_id": order.id}
        res = await tools.execute(name, args)
        tool_trace.append({"tool": name, "arguments": args, "result": res})
        called_names.add(name)
        return res

    status_info = await ensure_tool("get_order_status")
    rider_info = await ensure_tool("get_rider_and_eta")
    dispatch_info = await ensure_tool("get_dispatch_history")
    delay = await ensure_tool("classify_delay_reason")

    # Persist delay reason for ops triage dashboard
    order.delay_reason = delay["code"]

    # Grounding guardrail: if LLM answer omits/contradicts exact status, use verified template
    if llm_answer and status_info["status"] not in llm_answer.upper():
        llm_answer = None
        provider = "deterministic-tools"

    answer = llm_answer or _synthesize_grounded_answer(
        question, status_info, rider_info, dispatch_info, delay
    )

    return {
        "order_id": order.id,
        "question": question,
        "answer": answer,
        "grounding": {
            "status": status_info["status"],
            "payment_status": status_info["payment_status"],
            "total": status_info["total"],
            "rider_id": status_info["rider_id"],
            "rider_online": rider_info["rider_online"],
            "eta_seconds": rider_info["eta_seconds"],
            "eta_minutes": rider_info["eta_minutes"],
            "distance_remaining_km": rider_info["distance_remaining_km"],
            "is_delayed": delay.get("is_delayed", False),
        },
        "delay_classification": delay,
        "tool_calls": tool_trace,
        "provider": provider,
    }
