from __future__ import annotations

from fastapi import APIRouter, Depends, status
from sqlalchemy import select

from app.api.deps import CurrentActor, get_current_actor
from app.db import get_db
from app.errors import AppError
from app.models import Restaurant, Rider, User, new_id
from app.schemas import AuthResponse, LoginRequest, RegisterRequest
from app.security import create_access_token, hash_password, verify_password
from app.state_machine import Role

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest) -> AuthResponse:
    db = get_db()
    async with db.write_tx() as session:
        existing = (
            await session.execute(select(User.id).where(User.email == payload.email))
        ).scalar_one_or_none()
        if existing is not None:
            raise AppError(
                "EMAIL_ALREADY_EXISTS",
                "An account with this email already exists",
                status_code=409,
            )

        user_id = new_id("usr")
        user = User(
            id=user_id,
            email=payload.email,
            name=payload.name.strip(),
            password_hash=hash_password(payload.password),
            role=payload.role.value,
        )
        session.add(user)
        await session.flush()

        actor_id = user_id
        if payload.role == Role.RESTAURANT:
            rest_id = new_id("rst")
            restaurant = Restaurant(
                id=rest_id,
                owner_user_id=user_id,
                name=(payload.restaurant_name or payload.name).strip(),
                lat=payload.lat if payload.lat is not None else 12.9716,
                lng=payload.lng if payload.lng is not None else 77.5946,
            )
            session.add(restaurant)
            actor_id = rest_id
        elif payload.role == Role.RIDER:
            rider_id = new_id("rid")
            rider = Rider(
                id=rider_id,
                user_id=user_id,
                name=payload.name.strip(),
                capacity=payload.rider_capacity,
                active_load=0,
            )
            session.add(rider)
            actor_id = rider_id

    token = create_access_token(actor_id, payload.role.value, extra_claims={"uid": user_id})
    return AuthResponse(
        access_token=token,
        actor_id=actor_id,
        user_id=user_id,
        role=payload.role,
        name=payload.name.strip(),
        email=payload.email,
    )


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest) -> AuthResponse:
    db = get_db()
    async with db.session() as session:
        user = (
            await session.execute(select(User).where(User.email == payload.email))
        ).scalar_one_or_none()
        if user is None or not verify_password(payload.password, user.password_hash):
            raise AppError(
                "INVALID_CREDENTIALS",
                "Invalid email or password",
                status_code=401,
            )

        actor_id = user.id
        role = Role(user.role)
        if role == Role.RESTAURANT:
            rest = (
                await session.execute(
                    select(Restaurant.id).where(Restaurant.owner_user_id == user.id)
                )
            ).scalar_one_or_none()
            if rest:
                actor_id = rest
        elif role == Role.RIDER:
            rider = (
                await session.execute(select(Rider.id).where(Rider.user_id == user.id))
            ).scalar_one_or_none()
            if rider:
                actor_id = rider

    token = create_access_token(actor_id, role.value, extra_claims={"uid": user.id})
    return AuthResponse(
        access_token=token,
        actor_id=actor_id,
        user_id=user.id,
        role=role,
        name=user.name,
        email=user.email,
    )


@router.get("/me")
async def me(actor: CurrentActor = Depends(get_current_actor)) -> dict:
    db = get_db()
    async with db.session() as session:
        user = await session.get(User, actor.user_id)
        if user is None:
            raise AppError("NOT_FOUND", "User not found", status_code=404)
        extra = {}
        if actor.role == Role.RIDER:
            rider = await session.get(Rider, actor.actor_id)
            if rider:
                extra = {
                    "capacity": rider.capacity,
                    "active_load": rider.active_load,
                    "last_lat": rider.last_lat,
                    "last_lng": rider.last_lng,
                }
        elif actor.role == Role.RESTAURANT:
            rest = await session.get(Restaurant, actor.actor_id)
            if rest:
                extra = {
                    "restaurant_name": rest.name,
                    "lat": rest.lat,
                    "lng": rest.lng,
                }
        return {
            "actor_id": actor.actor_id,
            "user_id": user.id,
            "role": actor.role.value,
            "name": user.name,
            "email": user.email,
            **extra,
        }
