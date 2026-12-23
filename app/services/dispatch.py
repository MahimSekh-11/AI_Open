from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Deque, Dict, List, Optional

from sqlalchemy import and_, select, update
from sqlalchemy.exc import IntegrityError

from app.config import get_settings
from app.db import Database, as_utc, get_db, iso_utc, utcnow
from app.errors import AppError
from app.models import DispatchOffer, Order, Rider, new_id
from app.services.geo import compute_eta, estimate_batch_detour_km, haversine_km
from app.services.realtime import emit_order_event, record_order_event
from app.services.store import RealtimeStore, get_store
from app.services.surge import compute_surge_snapshot
from app.state_machine import OfferStatus, OrderStatus

logger = logging.getLogger("tomato.dispatch")


@dataclass
class DispatchMetrics:
    offers_created: int = 0
    offers_accepted: int = 0
    offers_declined: int = 0
    offers_expired: int = 0
    batches_formed: int = 0
    races_rejected: int = 0
    capacity_rejections: int = 0
    expired_accept_rejections: int = 0
    assignment_latencies_ms: Deque[float] = field(default_factory=lambda: deque(maxlen=1000))

    def snapshot(self) -> Dict[str, Any]:
        lats = sorted(self.assignment_latencies_ms)
        def pct(p: float) -> float:
            if not lats:
                return 0.0
            idx = min(len(lats) - 1, int(round((p / 100.0) * (len(lats) - 1))))
            return round(lats[idx], 2)

        return {
            "offers_created": self.offers_created,
            "offers_accepted": self.offers_accepted,
            "offers_declined": self.offers_declined,
            "offers_expired": self.offers_expired,
            "batches_formed": self.batches_formed,
            "races_rejected": self.races_rejected,
            "capacity_rejections": self.capacity_rejections,
            "expired_accept_rejections": self.expired_accept_rejections,
            "assignment_latency_ms": {
                "count": len(lats),
                "p50": pct(50),
                "p95": pct(95),
                "p99": pct(99),
            },
        }


class DispatchEngine:
    """Async queue-driven dispatch engine with strict concurrency guarantees.

    Key safety invariants:
      1. Dispatch NEVER runs inside the HTTP request handler — orders are enqueued
         onto the async dispatch queue when transitioning to READY.
      2. Zero double assignment: accept_offer executes an atomic DB conditional UPDATE
         (`WHERE id=:order_id AND rider_id IS NULL AND status='READY'`) backed by a
         database-level partial UNIQUE INDEX (`uq_accepted_offer_per_order`).
      3. Zero capacity violation: rider load increment is guarded atomically
         (`WHERE id=:rider_id AND active_load < capacity`) plus CHECK constraint.
      4. Strict 30s timeout: expired offers are rejected with 409 OFFER_EXPIRED even
         if the sweeper hasn't flipped the status column yet, and the sweeper
         automatically re-queues the order to the next nearest available rider.
      5. Bonus: route batching (2 orders on one route) + surge-aware assignment.
    """

    def __init__(
        self,
        db: Database | None = None,
        store: RealtimeStore | None = None,
    ) -> None:
        self.db = db or get_db()
        self.store = store or get_store()
        self.metrics = DispatchMetrics()
        self._running = False
        self._tasks: List[asyncio.Task[None]] = []
        # Track cooldowns for orders with no available rider to avoid tight spin loops
        self._retry_after: Dict[str, float] = {}

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        settings = get_settings()
        concurrency = max(1, settings.dispatch_worker_concurrency)
        for i in range(concurrency):
            self._tasks.append(
                asyncio.create_task(self._worker_loop(i), name=f"dispatch-worker-{i}")
            )
        self._tasks.append(asyncio.create_task(self._sweeper_loop(), name="dispatch-sweeper"))
        logger.info("DispatchEngine started with %d workers + sweeper", concurrency)

    async def stop(self) -> None:
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("DispatchEngine stopped")

    async def enqueue_order(self, order_id: str, reason: str = "order_ready") -> None:
        self._retry_after.pop(order_id, None)
        await self.store.enqueue_dispatch(order_id, reason=reason)

    async def _worker_loop(self, worker_id: int) -> None:
        while self._running:
            try:
                job = await self.store.dequeue_dispatch(timeout=0.5)
                if job is None:
                    continue
                order_id = job.get("order_id")
                if not order_id:
                    continue
                await self.dispatch_single_order(order_id)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Dispatch worker %d error: %s", worker_id, exc)
                await asyncio.sleep(0.2)

    async def _sweeper_loop(self) -> None:
        settings = get_settings()
        interval = max(0.25, settings.dispatch_poll_interval_seconds)
        while self._running:
            try:
                await self.expire_stale_offers()
                await self.requeue_unassigned_ready_orders()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Dispatch sweeper error: %s", exc)
            await asyncio.sleep(interval)

    async def expire_stale_offers(self) -> int:
        """Expire PENDING offers past expires_at and re-enqueue their orders."""
        now = utcnow()
        expired_order_ids: List[str] = []
        expired_events: List[tuple[str, str, int]] = []

        async with self.db.write_tx() as session:
            stmt = select(DispatchOffer).where(
                DispatchOffer.status == OfferStatus.PENDING.value,
                DispatchOffer.expires_at <= now,
            )
            stale_offers = (await session.execute(stmt)).scalars().all()
            if not stale_offers:
                return 0

            for offer in stale_offers:
                res = await session.execute(
                    update(DispatchOffer)
                    .where(
                        DispatchOffer.id == offer.id,
                        DispatchOffer.status == OfferStatus.PENDING.value,
                    )
                    .values(status=OfferStatus.EXPIRED.value, responded_at=now)
                )
                if res.rowcount == 1:
                    self.metrics.offers_expired += 1
                    expired_order_ids.append(offer.order_id)
                    expired_events.append((offer.order_id, offer.id, offer.attempt_number))
                    await record_order_event(
                        session,
                        order_id=offer.order_id,
                        event_type="dispatch.expired",
                        payload={
                            "offer_id": offer.id,
                            "rider_id": offer.rider_id,
                            "attempt_number": offer.attempt_number,
                        },
                    )

        for oid, offer_id, attempt in expired_events:
            await emit_order_event(
                oid,
                "dispatch.expired",
                {"offer_id": offer_id, "attempt_number": attempt},
                store=self.store,
            )
            await self.enqueue_order(oid, reason="offer_expired")
        return len(expired_order_ids)

    async def requeue_unassigned_ready_orders(self) -> int:
        """Ensure READY orders with no active offer get re-offered once riders free up."""
        now = utcnow()
        now_mono = time.monotonic()
        requeued = 0

        async with self.db.session() as session:
            ready_orders = (
                await session.execute(
                    select(Order.id).where(
                        Order.status == OrderStatus.READY.value,
                        Order.rider_id.is_(None),
                    )
                )
            ).scalars().all()
            if not ready_orders:
                return 0

            active_offer_orders = set(
                (
                    await session.execute(
                        select(DispatchOffer.order_id).where(
                            DispatchOffer.order_id.in_(ready_orders),
                            DispatchOffer.status == OfferStatus.PENDING.value,
                            DispatchOffer.expires_at > now,
                        )
                    )
                ).scalars().all()
            )

        for oid in ready_orders:
            if oid in active_offer_orders:
                continue
            retry_at = self._retry_after.get(oid, 0.0)
            if now_mono < retry_at:
                continue
            self._retry_after[oid] = now_mono + 1.5
            await self.store.enqueue_dispatch(oid, reason="sweeper_retry")
            requeued += 1
        return requeued

    async def dispatch_single_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        """Attempt to create the single best PENDING offer for a READY unassigned order."""
        lock_token = await self.store.acquire_order_lock(order_id, ttl_ms=4000)
        if lock_token is None:
            return None

        settings = get_settings()
        try:
            now = utcnow()
            async with self.db.session() as session:
                order = await session.get(Order, order_id)
                if order is None:
                    return None
                if order.status != OrderStatus.READY.value or order.rider_id is not None:
                    return None

                # Already has an active unexpired pending offer? Skip.
                existing_pending = (
                    await session.execute(
                        select(DispatchOffer.id).where(
                            DispatchOffer.order_id == order_id,
                            DispatchOffer.status == OfferStatus.PENDING.value,
                            DispatchOffer.expires_at > now,
                        )
                    )
                ).scalar_one_or_none()
                if existing_pending is not None:
                    return None

                # Riders who already declined/timed-out for this order (avoid re-offering immediately)
                past_offers = (
                    await session.execute(
                        select(DispatchOffer.rider_id, DispatchOffer.status).where(
                            DispatchOffer.order_id == order_id
                        )
                    )
                ).all()
                excluded_rider_ids = {
                    rid for rid, st in past_offers
                    if st in (OfferStatus.DECLINED.value, OfferStatus.EXPIRED.value)
                }
                attempt_number = len(past_offers) + 1

                # Load surge snapshot for surge-aware assignment (Bonus)
                surge = await compute_surge_snapshot(session, self.store, use_cache=True)
                surge_mult = surge["multiplier"]

                # Expand search radius progressively across attempts (and slightly wider under surge)
                radii = settings.search_radii
                surge_boost_km = 2.0 if surge_mult >= 1.3 else 0.0
                start_idx = min(len(radii) - 1, max(0, (attempt_number - 1) // 3))
                search_sequence = [r + surge_boost_km for r in radii[start_idx:]]

                # Fetch active rider rows with capacity metadata
                candidate = None
                for radius_km in search_sequence:
                    nearby = await self.store.find_nearby_riders(
                        order.pickup_lat, order.pickup_lng, radius_km=radius_km, limit=60
                    )
                    if not nearby:
                        continue

                    # Allow re-offering previously expired riders only after everyone else is tried
                    eligible_recs = [r for r in nearby if r.rider_id not in excluded_rider_ids]
                    if not eligible_recs and len(excluded_rider_ids) >= len(nearby):
                        # Reset exclusion cycle on widest wave if no fresh riders exist
                        if radius_km == search_sequence[-1]:
                            eligible_recs = nearby
                    if not eligible_recs:
                        continue

                    rider_ids = [r.rider_id for r in eligible_recs]
                    rider_rows = {
                        row.id: row
                        for row in (
                            await session.execute(
                                select(Rider).where(
                                    Rider.id.in_(rider_ids),
                                    Rider.is_active.is_(True),
                                    Rider.active_load < Rider.capacity,
                                )
                            )
                        ).scalars().all()
                    }
                    if not rider_rows:
                        continue

                    # Check pending offers count per candidate so we don't spam one rider
                    # with 50 simultaneous offers while others sit idle.
                    pending_by_rider: Dict[str, int] = {}
                    pending_rows = (
                        await session.execute(
                            select(DispatchOffer.rider_id).where(
                                DispatchOffer.rider_id.in_(list(rider_rows.keys())),
                                DispatchOffer.status == OfferStatus.PENDING.value,
                                DispatchOffer.expires_at > now,
                            )
                        )
                    ).all()
                    for (rid,) in pending_rows:
                        pending_by_rider[rid] = pending_by_rider.get(rid, 0) + 1

                    # Fetch existing active assigned orders for route batching evaluation
                    existing_orders_by_rider: Dict[str, List[Order]] = {}
                    if settings.enable_batching:
                        busy_ids = [
                            rid for rid, row in rider_rows.items() if row.active_load > 0
                        ]
                        if busy_ids:
                            active_ord_rows = (
                                await session.execute(
                                    select(Order).where(
                                        Order.rider_id.in_(busy_ids),
                                        Order.status.in_(
                                            [OrderStatus.READY.value, OrderStatus.PICKED_UP.value]
                                        ),
                                    )
                                )
                            ).scalars().all()
                            for ao in active_ord_rows:
                                if ao.rider_id:
                                    existing_orders_by_rider.setdefault(ao.rider_id, []).append(ao)

                    scored_candidates = []
                    fallback_candidates = []
                    for rec in eligible_recs:
                        rider = rider_rows.get(rec.rider_id)
                        if rider is None:
                            continue
                        free_slots = rider.capacity - rider.active_load
                        pending_cnt = pending_by_rider.get(rider.id, 0)
                        if free_slots <= 0:
                            continue
                        # Soft guard: skip rider if they already have >= free_slots pending offers
                        if pending_cnt >= free_slots:
                            continue

                        dist_km = rec.distance_km
                        batch_order_id: Optional[str] = None
                        # Lower score = better match
                        score = dist_km

                        if rider.active_load > 0:
                            if not settings.enable_batching:
                                continue
                            # Evaluate route batching feasibility (Bonus!)
                            rider_orders = existing_orders_by_rider.get(rider.id, [])
                            best_batch = None
                            for existing in rider_orders:
                                pickup_sep, detour_km = estimate_batch_detour_km(
                                    (existing.pickup_lat, existing.pickup_lng),
                                    (existing.dropoff_lat, existing.dropoff_lng),
                                    (order.pickup_lat, order.pickup_lng),
                                    (order.dropoff_lat, order.dropoff_lng),
                                )
                                if (
                                    pickup_sep <= settings.batch_pickup_max_km
                                    and detour_km <= settings.batch_max_detour_km
                                ):
                                    if best_batch is None or detour_km < best_batch[1]:
                                        best_batch = (existing.id, detour_km)
                            if best_batch is None:
                                # Keep as fallback under heavy load so orders never starve
                                # when a rider still has free carrying capacity.
                                fallback_candidates.append(
                                    (dist_km + 1.2 + pending_cnt * 0.4, dist_km, rider, rec, None)
                                )
                                continue
                            batch_order_id = best_batch[0]
                            detour_km = best_batch[1]
                            # Under surge, reward batching strongly to multiply fleet throughput
                            batch_bonus = 0.85 if surge_mult >= 1.25 else 0.35
                            score = dist_km + (detour_km * 0.5) - batch_bonus
                        else:
                            # Slightly favor riders with zero pending offers
                            score += pending_cnt * 0.4

                        # Under surge, mildly reward riders who are actively moving toward pickup
                        if surge_mult >= 1.3 and rec.speed_mps and rec.speed_mps >= 4.0:
                            score -= 0.15

                        scored_candidates.append(
                            (score, dist_km, rider, rec, batch_order_id)
                        )

                    if scored_candidates:
                        scored_candidates.sort(key=lambda x: (x[0], x[1]))
                        candidate = scored_candidates[0]
                        break
                    if fallback_candidates and radius_km == search_sequence[-1]:
                        fallback_candidates.sort(key=lambda x: (x[0], x[1]))
                        candidate = fallback_candidates[0]
                        break

                if candidate is None:
                    # Wait briefly before sweeper retries
                    self._retry_after[order_id] = time.monotonic() + 1.5
                    return None

                score, dist_km, chosen_rider, _chosen_rec, batch_order_id = candidate
                chosen_rider_id = chosen_rider.id

            # IMPORTANT: Read session is now CLOSED before acquiring write_tx
            # to eliminate nested-session connection pool starvation under high concurrency.
            expires_at = now + timedelta(seconds=settings.offer_ttl_seconds)
            offer_id = new_id("off")

            async with self.db.write_tx() as wsession:
                # Re-check order is still READY & unassigned before inserting offer
                fresh_order = await wsession.get(Order, order_id)
                if (
                    fresh_order is None
                    or fresh_order.status != OrderStatus.READY.value
                    or fresh_order.rider_id is not None
                ):
                    return None

                still_pending = (
                    await wsession.execute(
                        select(DispatchOffer.id).where(
                            DispatchOffer.order_id == order_id,
                            DispatchOffer.status == OfferStatus.PENDING.value,
                            DispatchOffer.expires_at > now,
                        )
                    )
                ).scalar_one_or_none()
                if still_pending is not None:
                    return None

                offer = DispatchOffer(
                    id=offer_id,
                    order_id=order_id,
                    rider_id=chosen_rider_id,
                    status=OfferStatus.PENDING.value,
                    attempt_number=attempt_number,
                    distance_km=round(dist_km, 4),
                    score=round(score, 4),
                    batch_order_id=batch_order_id,
                    surge_multiplier=surge_mult,
                    expires_at=expires_at,
                    created_at=now,
                )
                wsession.add(offer)
                fresh_order.dispatch_attempts = max(fresh_order.dispatch_attempts, attempt_number)
                fresh_order.updated_at = now
                await record_order_event(
                    wsession,
                    order_id=order_id,
                    event_type="dispatch.offered",
                    payload={
                        "offer_id": offer_id,
                        "rider_id": chosen_rider_id,
                        "distance_km": round(dist_km, 3),
                        "attempt_number": attempt_number,
                        "expires_at": iso_utc(expires_at),
                        "batch_order_id": batch_order_id,
                        "surge_multiplier": surge_mult,
                    },
                )

            self.metrics.offers_created += 1
            self._retry_after.pop(order_id, None)

            event_payload = {
                "offer_id": offer_id,
                "rider_id": chosen_rider_id,
                "distance_km": round(dist_km, 3),
                "attempt_number": attempt_number,
                "expires_at": iso_utc(expires_at),
                "batch_order_id": batch_order_id,
                "surge_multiplier": surge_mult,
            }
            await emit_order_event(order_id, "dispatch.offered", event_payload, store=self.store)
            return event_payload

        except IntegrityError:
            # Another concurrent worker already created a pending offer for this order.
            return None
        finally:
            await self.store.release_order_lock(order_id, lock_token)

    async def accept_offer(self, rider_id: str, offer_id: str) -> Dict[str, Any]:
        """Atomically accept a dispatch offer with zero double-assignment & zero capacity breach."""
        now = utcnow()
        should_redispatch_order: Optional[str] = None
        error_to_raise: Optional[AppError] = None
        result_payload: Optional[Dict[str, Any]] = None
        event_data: Optional[Dict[str, Any]] = None
        order_id_for_event: Optional[str] = None

        try:
            async with self.db.write_tx() as session:
                offer = await session.get(DispatchOffer, offer_id)
                if offer is None:
                    raise AppError("OFFER_NOT_FOUND", "Dispatch offer not found", status_code=404)
                if offer.rider_id != rider_id:
                    raise AppError(
                        "FORBIDDEN",
                        "Offer does not belong to this rider",
                        status_code=403,
                    )

                order_id = offer.order_id
                expires_at = as_utc(offer.expires_at)

                # 1) Check offer expiry BEFORE allowing acceptance (even if sweeper hasn't run yet!)
                if offer.status == OfferStatus.EXPIRED.value or (
                    offer.status == OfferStatus.PENDING.value and expires_at is not None and expires_at <= now
                ):
                    if offer.status == OfferStatus.PENDING.value:
                        await session.execute(
                            update(DispatchOffer)
                            .where(
                                DispatchOffer.id == offer_id,
                                DispatchOffer.status == OfferStatus.PENDING.value,
                            )
                            .values(status=OfferStatus.EXPIRED.value, responded_at=now)
                        )
                        await record_order_event(
                            session,
                            order_id=order_id,
                            event_type="dispatch.expired",
                            actor_id=rider_id,
                            actor_role="rider",
                            payload={"offer_id": offer_id, "reason": "accepted_after_timeout"},
                        )
                    self.metrics.offers_expired += 1
                    self.metrics.expired_accept_rejections += 1
                    should_redispatch_order = order_id
                    error_to_raise = AppError(
                        "OFFER_EXPIRED",
                        "Offer has expired and can no longer be accepted",
                        status_code=409,
                        details={"offer_id": offer_id, "expires_at": iso_utc(expires_at)},
                    )
                    # Commit the EXPIRED status update cleanly!
                elif offer.status != OfferStatus.PENDING.value:
                    self.metrics.races_rejected += 1
                    raise AppError(
                        "OFFER_NOT_PENDING",
                        f"Offer is no longer pending (status: {offer.status})",
                        status_code=409,
                        details={"offer_id": offer_id, "status": offer.status},
                    )
                else:
                    # 2) Atomic Compare-And-Swap on ORDER: ONLY succeeds if rider_id IS NULL and status='READY'
                    order_upd = await session.execute(
                        update(Order)
                        .where(
                            and_(
                                Order.id == order_id,
                                Order.rider_id.is_(None),
                                Order.status == OrderStatus.READY.value,
                            )
                        )
                        .values(
                            rider_id=rider_id,
                            assigned_at=now,
                            updated_at=now,
                        )
                    )
                    if order_upd.rowcount != 1:
                        await session.execute(
                            update(DispatchOffer)
                            .where(
                                DispatchOffer.id == offer_id,
                                DispatchOffer.status == OfferStatus.PENDING.value,
                            )
                            .values(status=OfferStatus.SUPERSEDED.value, responded_at=now)
                        )
                        self.metrics.races_rejected += 1
                        error_to_raise = AppError(
                            "ORDER_ALREADY_ASSIGNED",
                            "Order has already been assigned to another rider or is no longer READY",
                            status_code=409,
                            details={"order_id": order_id},
                        )
                    else:
                        # 3) Atomic Capacity Guard on RIDER: ONLY succeeds if active_load < capacity
                        rider_upd = await session.execute(
                            update(Rider)
                            .where(
                                and_(
                                    Rider.id == rider_id,
                                    Rider.is_active.is_(True),
                                    Rider.active_load < Rider.capacity,
                                )
                            )
                            .values(active_load=Rider.active_load + 1)
                        )
                        if rider_upd.rowcount != 1:
                            # Revert order claim inside the same transaction!
                            await session.execute(
                                update(Order)
                                .where(
                                    Order.id == order_id,
                                    Order.rider_id == rider_id,
                                )
                                .values(rider_id=None, assigned_at=None, updated_at=now)
                            )
                            await session.execute(
                                update(DispatchOffer)
                                .where(
                                    DispatchOffer.id == offer_id,
                                    DispatchOffer.status == OfferStatus.PENDING.value,
                                )
                                .values(status=OfferStatus.CAPACITY_FULL.value, responded_at=now)
                            )
                            await record_order_event(
                                session,
                                order_id=order_id,
                                event_type="dispatch.capacity_rejected",
                                actor_id=rider_id,
                                actor_role="rider",
                                payload={"offer_id": offer_id},
                            )
                            self.metrics.capacity_rejections += 1
                            should_redispatch_order = order_id
                            error_to_raise = AppError(
                                "RIDER_AT_CAPACITY",
                                "Rider has reached maximum concurrent order capacity",
                                status_code=409,
                                details={"rider_id": rider_id},
                            )
                        else:
                            # 4) Mark this offer ACCEPTED (enforced by partial UNIQUE INDEX uq_accepted_offer_per_order)
                            offer_upd = await session.execute(
                                update(DispatchOffer)
                                .where(
                                    DispatchOffer.id == offer_id,
                                    DispatchOffer.status == OfferStatus.PENDING.value,
                                )
                                .values(status=OfferStatus.ACCEPTED.value, responded_at=now)
                            )
                            if offer_upd.rowcount != 1:
                                raise IntegrityError("Offer status changed concurrently", {}, None)

                            # 5) Supersede all other pending offers for this order
                            await session.execute(
                                update(DispatchOffer)
                                .where(
                                    DispatchOffer.order_id == order_id,
                                    DispatchOffer.id != offer_id,
                                    DispatchOffer.status == OfferStatus.PENDING.value,
                                )
                                .values(status=OfferStatus.SUPERSEDED.value, responded_at=now)
                            )

                            order = await session.get(Order, order_id)
                            rider = await session.get(Rider, rider_id)

                            # Link batch_id if rider already holds another active order
                            batch_id: Optional[str] = None
                            if rider and rider.active_load >= 2:
                                peer_order = (
                                    await session.execute(
                                        select(Order).where(
                                            Order.rider_id == rider_id,
                                            Order.id != order_id,
                                            Order.status.in_(
                                                [OrderStatus.READY.value, OrderStatus.PICKED_UP.value]
                                            ),
                                        )
                                    )
                                ).scalars().first()
                                if peer_order is not None:
                                    batch_id = peer_order.batch_id or new_id("bat")
                                    peer_order.batch_id = batch_id
                                    order.batch_id = batch_id
                                    self.metrics.batches_formed += 1

                            loc = await self.store.get_rider_location(rider_id)
                            eta = compute_eta(
                                status=order.status,
                                pickup_lat=order.pickup_lat,
                                pickup_lng=order.pickup_lng,
                                dropoff_lat=order.dropoff_lat,
                                dropoff_lng=order.dropoff_lng,
                                rider_lat=loc.lat if loc else rider.last_lat,
                                rider_lng=loc.lng if loc else rider.last_lng,
                                rider_speed_mps=loc.speed_mps if loc else rider.last_speed_mps,
                                now=now,
                            )
                            order.eta_seconds = eta["eta_seconds"]

                            if order.ready_at is not None:
                                latency_ms = (
                                    (now - as_utc(order.ready_at)).total_seconds() * 1000.0
                                )
                                self.metrics.assignment_latencies_ms.append(max(0.0, latency_ms))

                            self.metrics.offers_accepted += 1
                            await record_order_event(
                                session,
                                order_id=order_id,
                                event_type="dispatch.assigned",
                                actor_id=rider_id,
                                actor_role="rider",
                                payload={
                                    "offer_id": offer_id,
                                    "rider_id": rider_id,
                                    "batch_id": batch_id,
                                    "active_load": rider.active_load,
                                    "capacity": rider.capacity,
                                    "eta_seconds": eta["eta_seconds"],
                                },
                            )
                            order_id_for_event = order_id
                            event_data = {
                                "offer_id": offer_id,
                                "rider_id": rider_id,
                                "batch_id": batch_id,
                                "eta": eta,
                                "rider_location": {
                                    "lat": loc.lat if loc else rider.last_lat,
                                    "lng": loc.lng if loc else rider.last_lng,
                                }
                                if (loc or rider.last_lat is not None)
                                else None,
                            }
                            result_payload = {
                                "offer_id": offer_id,
                                "order_id": order_id,
                                "rider_id": rider_id,
                                "status": OfferStatus.ACCEPTED.value,
                                "active_load": rider.active_load,
                                "capacity": rider.capacity,
                                "batch_id": batch_id,
                                "eta_seconds": eta["eta_seconds"],
                                "eta_minutes": eta["eta_minutes"],
                                "estimated_arrival_at": eta["estimated_arrival_at"],
                            }
        except IntegrityError:
            self.metrics.races_rejected += 1
            raise AppError(
                "ORDER_ALREADY_ASSIGNED",
                "Order was concurrently assigned to another rider",
                status_code=409,
            )

        if should_redispatch_order:
            await self.enqueue_order(should_redispatch_order, reason="offer_failed_retry")
        if error_to_raise is not None:
            raise error_to_raise

        if order_id_for_event and event_data:
            await emit_order_event(
                order_id_for_event, "dispatch.assigned", event_data, store=self.store
            )
        return result_payload  # type: ignore[return-value]

    async def decline_offer(self, rider_id: str, offer_id: str) -> Dict[str, Any]:
        now = utcnow()
        async with self.db.write_tx() as session:
            offer = await session.get(DispatchOffer, offer_id)
            if offer is None:
                raise AppError("OFFER_NOT_FOUND", "Dispatch offer not found", status_code=404)
            if offer.rider_id != rider_id:
                raise AppError("FORBIDDEN", "Offer does not belong to this rider", status_code=403)
            if offer.status != OfferStatus.PENDING.value:
                raise AppError(
                    "OFFER_NOT_PENDING",
                    f"Offer cannot be declined (status: {offer.status})",
                    status_code=409,
                )
            await session.execute(
                update(DispatchOffer)
                .where(
                    DispatchOffer.id == offer_id,
                    DispatchOffer.status == OfferStatus.PENDING.value,
                )
                .values(status=OfferStatus.DECLINED.value, responded_at=now)
            )
            order_id = offer.order_id
            await record_order_event(
                session,
                order_id=order_id,
                event_type="dispatch.declined",
                actor_id=rider_id,
                actor_role="rider",
                payload={"offer_id": offer_id},
            )

        self.metrics.offers_declined += 1
        await emit_order_event(
            order_id,
            "dispatch.declined",
            {"offer_id": offer_id, "rider_id": rider_id},
            store=self.store,
        )
        await self.enqueue_order(order_id, reason="offer_declined")
        return {"offer_id": offer_id, "order_id": order_id, "status": OfferStatus.DECLINED.value}

    async def list_pending_offers(self, rider_id: str) -> List[Dict[str, Any]]:
        now = utcnow()
        async with self.db.session() as session:
            rows = (
                await session.execute(
                    select(DispatchOffer, Order)
                    .join(Order, Order.id == DispatchOffer.order_id)
                    .where(
                        DispatchOffer.rider_id == rider_id,
                        DispatchOffer.status == OfferStatus.PENDING.value,
                        DispatchOffer.expires_at > now,
                        Order.status == OrderStatus.READY.value,
                        Order.rider_id.is_(None),
                    )
                    .order_by(DispatchOffer.created_at.asc())
                )
            ).all()

        return [
            {
                "offer_id": offer.id,
                "order_id": offer.order_id,
                "status": offer.status,
                "attempt_number": offer.attempt_number,
                "distance_km": round(offer.distance_km, 3),
                "batch_order_id": offer.batch_order_id,
                "surge_multiplier": round(offer.surge_multiplier, 2),
                "expires_at": iso_utc(offer.expires_at),
                "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
                "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
                "order_total": round(float(order.total), 2),
            }
            for offer, order in rows
        ]


_default_engine: DispatchEngine | None = None


def get_dispatch_engine() -> DispatchEngine:
    global _default_engine
    if _default_engine is None:
        _default_engine = DispatchEngine()
    return _default_engine


def set_dispatch_engine(engine: DispatchEngine) -> None:
    global _default_engine
    _default_engine = engine
