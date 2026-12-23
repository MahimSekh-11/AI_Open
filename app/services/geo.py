from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Optional

from app.state_machine import OrderStatus

EARTH_RADIUS_KM = 6371.0088
CITY_ROAD_FACTOR = 1.35  # Accounts for city street grid vs straight-line distance
DEFAULT_SPEED_MPS = 6.5  # ~23.4 km/h urban scooter/bike average
MIN_SPEED_MPS = 1.5
MAX_SPEED_MPS = 18.0
PICKUP_BUFFER_SECONDS = 90
DROPOFF_BUFFER_SECONDS = 45
UNASSIGNED_DISPATCH_BUFFER_SECONDS = 120


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def bearing_degrees(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_lambda = math.radians(lng2 - lng1)
    x = math.sin(d_lambda) * math.cos(phi2)
    y = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(d_lambda)
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def angular_diff_degrees(a: float, b: float) -> float:
    diff = abs(a - b) % 360.0
    return min(diff, 360.0 - diff)


def effective_speed_mps(speed_mps: Optional[float]) -> float:
    if speed_mps is None or speed_mps <= 0.1:
        return DEFAULT_SPEED_MPS
    # Blend observed speed with urban baseline to smooth noisy GPS readings
    blended = 0.65 * speed_mps + 0.35 * DEFAULT_SPEED_MPS
    return max(MIN_SPEED_MPS, min(MAX_SPEED_MPS, blended))


def travel_seconds(distance_km: float, speed_mps: Optional[float] = None) -> int:
    road_km = max(0.0, distance_km) * CITY_ROAD_FACTOR
    speed = effective_speed_mps(speed_mps)
    return int(round((road_km * 1000.0) / speed))


def estimate_batch_detour_km(
    existing_pickup: tuple[float, float],
    existing_dropoff: tuple[float, float],
    new_pickup: tuple[float, float],
    new_dropoff: tuple[float, float],
) -> tuple[float, float]:
    """Return (pickup_separation_km, extra_route_detour_km) for batching 2 orders."""
    pickup_sep = haversine_km(*existing_pickup, *new_pickup)
    base_route = haversine_km(*existing_pickup, *existing_dropoff)

    # Option A: P1 -> P2 -> D1 -> D2
    route_a = (
        pickup_sep
        + haversine_km(*new_pickup, *existing_dropoff)
        + haversine_km(*existing_dropoff, *new_dropoff)
    )
    # Option B: P1 -> P2 -> D2 -> D1
    route_b = (
        pickup_sep
        + haversine_km(*new_pickup, *new_dropoff)
        + haversine_km(*new_dropoff, *existing_dropoff)
    )
    best_batched = min(route_a, route_b)
    # Compare against serving both orders independently from the same pickup area
    solo_new = haversine_km(*new_pickup, *new_dropoff)
    detour_vs_best = max(0.0, best_batched - max(base_route, solo_new))
    return pickup_sep, detour_vs_best


def compute_eta(
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_lat: Optional[float] = None,
    rider_lng: Optional[float] = None,
    rider_speed_mps: Optional[float] = None,
    prep_remaining_seconds: int = 0,
    now: Optional[datetime] = None,
) -> dict:
    """Compute realistic ETA breakdown for any order phase."""
    now_dt = now or datetime.now(timezone.utc)
    st = OrderStatus(status)

    if st in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        return {
            "eta_seconds": 0,
            "eta_minutes": 0.0,
            "distance_remaining_km": 0.0,
            "estimated_arrival_at": now_dt.isoformat().replace("+00:00", "Z"),
            "phase": st.value.lower(),
            "speed_mps": round(effective_speed_mps(rider_speed_mps), 2),
        }

    order_dist_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    speed = effective_speed_mps(rider_speed_mps)

    if st == OrderStatus.PICKED_UP:
        if rider_lat is not None and rider_lng is not None:
            rem_km = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
        else:
            rem_km = order_dist_km
        eta_sec = max(30, travel_seconds(rem_km, speed) + DROPOFF_BUFFER_SECONDS)
        phase = "in_transit"
    elif st == OrderStatus.READY and rider_lat is not None and rider_lng is not None:
        to_pickup_km = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
        rem_km = to_pickup_km + order_dist_km
        eta_sec = max(
            60,
            travel_seconds(to_pickup_km, speed)
            + PICKUP_BUFFER_SECONDS
            + travel_seconds(order_dist_km, speed)
            + DROPOFF_BUFFER_SECONDS,
        )
        phase = "rider_to_pickup"
    elif st == OrderStatus.READY:
        rem_km = order_dist_km
        eta_sec = max(
            90,
            UNASSIGNED_DISPATCH_BUFFER_SECONDS
            + PICKUP_BUFFER_SECONDS
            + travel_seconds(order_dist_km, speed)
            + DROPOFF_BUFFER_SECONDS,
        )
        phase = "awaiting_rider"
    elif st == OrderStatus.ACCEPTED:
        rem_km = order_dist_km
        eta_sec = max(
            120,
            max(0, prep_remaining_seconds)
            + PICKUP_BUFFER_SECONDS
            + travel_seconds(order_dist_km, speed)
            + DROPOFF_BUFFER_SECONDS,
        )
        phase = "preparing"
    else:  # PLACED
        rem_km = order_dist_km
        eta_sec = max(
            180,
            max(300, prep_remaining_seconds)
            + PICKUP_BUFFER_SECONDS
            + travel_seconds(order_dist_km, speed)
            + DROPOFF_BUFFER_SECONDS,
        )
        phase = "placed"

    arrival = now_dt + timedelta(seconds=eta_sec)
    return {
        "eta_seconds": int(eta_sec),
        "eta_minutes": round(eta_sec / 60.0, 1),
        "distance_remaining_km": round(rem_km, 3),
        "estimated_arrival_at": arrival.isoformat().replace("+00:00", "Z"),
        "phase": phase,
        "speed_mps": round(speed, 2),
    }
