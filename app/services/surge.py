from __future__ import annotations

import time
from typing import Dict, Tuple

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.models import Order, Rider
from app.services.store import RealtimeStore, get_store
from app.state_machine import OrderStatus

_SURGE_CACHE_TTL_SECONDS = 1.5
_surge_cache: Dict[int, Tuple[float, dict]] = {}


def invalidate_surge_cache() -> None:
    _surge_cache.clear()


async def compute_surge_snapshot(
    session: AsyncSession,
    store: RealtimeStore | None = None,
    use_cache: bool = False,
) -> dict:
    """Compute live demand-to-supply surge multiplier.

    ratio = pending_ready_unassigned_orders / max(available_rider_slots, 1)
    multiplier scales smoothly from 1.0x up to MAX_SURGE_MULTIPLIER (default 2.0x).
    """
    settings = get_settings()
    st = store or get_store()
    cache_key = id(st)
    now_mono = time.monotonic()
    if use_cache:
        cached = _surge_cache.get(cache_key)
        if cached and (now_mono - cached[0]) < _SURGE_CACHE_TTL_SECONDS:
            return cached[1]

    unassigned_ready_q = select(func.count(Order.id)).where(
        Order.status == OrderStatus.READY.value,
        Order.rider_id.is_(None),
    )
    unassigned_ready = int((await session.execute(unassigned_ready_q)).scalar() or 0)

    active_orders_q = select(func.count(Order.id)).where(
        Order.status.in_(
            [
                OrderStatus.PLACED.value,
                OrderStatus.ACCEPTED.value,
                OrderStatus.READY.value,
                OrderStatus.PICKED_UP.value,
            ]
        )
    )
    active_orders = int((await session.execute(active_orders_q)).scalar() or 0)

    riders_res = await session.execute(
        select(Rider.id, Rider.capacity, Rider.active_load).where(Rider.is_active.is_(True))
    )
    online_riders = 0
    available_slots = 0
    for rid, cap, load in riders_res.all():
        if await st.is_rider_online(rid):
            online_riders += 1
            available_slots += max(0, int(cap) - int(load))

    demand_pressure = unassigned_ready + max(0, (active_orders - unassigned_ready) * 0.25)
    ratio = demand_pressure / max(available_slots, 1)

    if not settings.enable_surge:
        multiplier = 1.0
        level = "NORMAL"
    elif ratio <= 0.8:
        multiplier = 1.0
        level = "NORMAL"
    elif ratio <= 1.5:
        multiplier = round(min(settings.max_surge_multiplier, 1.0 + (ratio - 0.8) * 0.35), 2)
        level = "ELEVATED"
    elif ratio <= 2.5:
        multiplier = round(min(settings.max_surge_multiplier, 1.25 + (ratio - 1.5) * 0.35), 2)
        level = "HIGH"
    else:
        multiplier = round(min(settings.max_surge_multiplier, 1.6 + (ratio - 2.5) * 0.2), 2)
        level = "PEAK"

    snapshot = {
        "multiplier": multiplier,
        "level": level,
        "demand_supply_ratio": round(ratio, 2),
        "unassigned_ready_orders": unassigned_ready,
        "active_orders": active_orders,
        "online_riders": online_riders,
        "available_rider_slots": available_slots,
        "surge_enabled": settings.enable_surge,
    }
    _surge_cache[cache_key] = (now_mono, snapshot)
    return snapshot
