from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Optional

from fastapi import Depends, Query, Request

from app.errors import AppError
from app.security import decode_access_token
from app.state_machine import Role


@dataclass
class CurrentActor:
    actor_id: str  # user.id for customer/admin, rider.id for rider, restaurant.id for restaurant
    user_id: str
    role: Role
    claims: dict


def extract_bearer_token(
    request: Request,
    token_query: Optional[str] = None,
) -> str:
    auth_header = request.headers.get("Authorization")
    if auth_header:
        parts = auth_header.split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        raise AppError(
            "INVALID_AUTH_HEADER",
            "Authorization header must use Bearer <token> format",
            status_code=401,
        )
    if token_query:
        return token_query.strip()
    raise AppError(
        "AUTHENTICATION_REQUIRED",
        "Authentication Bearer token is required",
        status_code=401,
    )


def actor_from_token(token: str) -> CurrentActor:
    claims = decode_access_token(token)
    sub = str(claims["sub"])
    role_str = str(claims["role"]).lower()
    try:
        role = Role(role_str)
    except ValueError:
        raise AppError("INVALID_TOKEN", "Token contains an unknown role", status_code=401)
    user_id = str(claims.get("uid", sub))
    return CurrentActor(actor_id=sub, user_id=user_id, role=role, claims=claims)


async def get_current_actor(request: Request) -> CurrentActor:
    token = extract_bearer_token(request)
    return actor_from_token(token)


async def get_current_actor_stream(
    request: Request,
    token: Optional[str] = Query(default=None, description="Optional JWT for EventSource clients"),
) -> CurrentActor:
    raw = extract_bearer_token(request, token_query=token)
    return actor_from_token(raw)


def require_roles(*roles: Role) -> Callable:
    allowed = set(roles)

    async def _guard(actor: CurrentActor = Depends(get_current_actor)) -> CurrentActor:
        if actor.role not in allowed:
            raise AppError(
                "FORBIDDEN",
                f"Role '{actor.role.value}' is not authorized for this endpoint",
                status_code=403,
                details={"required_roles": sorted(r.value for r in allowed)},
            )
        return actor

    return _guard
