from __future__ import annotations

from enum import Enum
from typing import Dict, FrozenSet, Set


class Role(str, Enum):
    CUSTOMER = "customer"
    RESTAURANT = "restaurant"
    RIDER = "rider"
    ADMIN = "admin"


class OrderStatus(str, Enum):
    PLACED = "PLACED"
    ACCEPTED = "ACCEPTED"
    READY = "READY"
    PICKED_UP = "PICKED_UP"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class PaymentStatus(str, Enum):
    PENDING = "PENDING"
    PAID = "PAID"
    FAILED = "FAILED"
    REFUNDED = "REFUNDED"


class OfferStatus(str, Enum):
    PENDING = "PENDING"
    ACCEPTED = "ACCEPTED"
    DECLINED = "DECLINED"
    EXPIRED = "EXPIRED"
    SUPERSEDED = "SUPERSEDED"
    CANCELLED = "CANCELLED"
    CAPACITY_FULL = "CAPACITY_FULL"


ALLOWED_TRANSITIONS: Dict[OrderStatus, FrozenSet[OrderStatus]] = {
    OrderStatus.PLACED: frozenset({OrderStatus.ACCEPTED, OrderStatus.CANCELLED}),
    OrderStatus.ACCEPTED: frozenset({OrderStatus.READY, OrderStatus.CANCELLED}),
    OrderStatus.READY: frozenset({OrderStatus.PICKED_UP, OrderStatus.CANCELLED}),
    OrderStatus.PICKED_UP: frozenset({OrderStatus.DELIVERED}),
    OrderStatus.DELIVERED: frozenset(),
    OrderStatus.CANCELLED: frozenset(),
}

TERMINAL_STATUSES: FrozenSet[OrderStatus] = frozenset(
    {OrderStatus.DELIVERED, OrderStatus.CANCELLED}
)

# Roles permitted to perform each transition (admin is always allowed).
TRANSITION_ROLES: Dict[tuple[OrderStatus, OrderStatus], Set[Role]] = {
    (OrderStatus.PLACED, OrderStatus.ACCEPTED): {Role.RESTAURANT, Role.ADMIN},
    (OrderStatus.PLACED, OrderStatus.CANCELLED): {
        Role.CUSTOMER,
        Role.RESTAURANT,
        Role.ADMIN,
    },
    (OrderStatus.ACCEPTED, OrderStatus.READY): {Role.RESTAURANT, Role.ADMIN},
    (OrderStatus.ACCEPTED, OrderStatus.CANCELLED): {
        Role.CUSTOMER,
        Role.RESTAURANT,
        Role.ADMIN,
    },
    (OrderStatus.READY, OrderStatus.PICKED_UP): {Role.RIDER, Role.ADMIN},
    (OrderStatus.READY, OrderStatus.CANCELLED): {Role.RESTAURANT, Role.ADMIN},
    (OrderStatus.PICKED_UP, OrderStatus.DELIVERED): {Role.RIDER, Role.ADMIN},
}


def is_legal_transition(current: OrderStatus, target: OrderStatus) -> bool:
    return target in ALLOWED_TRANSITIONS.get(current, frozenset())


def allowed_roles_for_transition(
    current: OrderStatus, target: OrderStatus
) -> Set[Role]:
    return TRANSITION_ROLES.get((current, target), {Role.ADMIN})
