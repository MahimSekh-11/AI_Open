from __future__ import annotations

import uuid

from fastapi import APIRouter

from app.config import get_settings
from app.db import get_db
from app.errors import AppError
from app.models import Restaurant, Rider, User, new_id
from app.schemas import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderActor,
    EvalSimpleActor,
)
from app.security import create_access_token, hash_password
from app.state_machine import Role

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])

# Precompute once so bulk actor seeding (e.g., 100 riders + 300 customers) is instantaneous
_EVAL_PASSWORD_HASH = hash_password("eval-password-not-for-prod")


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(payload: EvalActorsRequest) -> EvalActorsResponse:
    """Exact evaluation test hook enabled via ENABLE_EVAL_HOOKS=true.

    Creates riders, restaurants, and customers near the requested coordinates and
    returns ready-to-use JWTs for each actor. Riders intentionally stay offline until
    they send their first POST /api/riders/:id/location ping so proximity tests are exact.
    """
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(
            "EVAL_HOOKS_DISABLED",
            "Evaluation hooks are disabled. Set ENABLE_EVAL_HOOKS=true to enable.",
            status_code=403,
        )

    db = get_db()
    riders_out: list[EvalRiderActor] = []
    restaurants_out: list[EvalSimpleActor] = []
    customers_out: list[EvalSimpleActor] = []

    base_lat = payload.near.lat
    base_lng = payload.near.lng
    batch_tag = uuid.uuid4().hex[:8]

    async with db.write_tx() as session:
        rider_specs = []
        for i in range(payload.riders):
            uid = new_id("usr")
            rid = new_id("rid")
            session.add(
                User(
                    id=uid,
                    email=f"eval-rider-{batch_tag}-{i}@tomato.local",
                    name=f"Eval Rider {i + 1}",
                    password_hash=_EVAL_PASSWORD_HASH,
                    role=Role.RIDER.value,
                )
            )
            rider_specs.append((i, uid, rid))

        rest_specs = []
        for i in range(payload.restaurants):
            uid = new_id("usr")
            rest_id = new_id("rst")
            session.add(
                User(
                    id=uid,
                    email=f"eval-rest-{batch_tag}-{i}@tomato.local",
                    name=f"Eval Kitchen {i + 1}",
                    password_hash=_EVAL_PASSWORD_HASH,
                    role=Role.RESTAURANT.value,
                )
            )
            rest_specs.append((i, uid, rest_id))

        for i in range(payload.customers):
            uid = new_id("usr")
            session.add(
                User(
                    id=uid,
                    email=f"eval-cust-{batch_tag}-{i}@tomato.local",
                    name=f"Eval Customer {i + 1}",
                    password_hash=_EVAL_PASSWORD_HASH,
                    role=Role.CUSTOMER.value,
                )
            )
            token = create_access_token(uid, Role.CUSTOMER.value, extra_claims={"uid": uid})
            customers_out.append(EvalSimpleActor(id=uid, token=token))

        # Flush parent User rows before child Rider/Restaurant rows (FK integrity)
        await session.flush()

        for i, uid, rid in rider_specs:
            session.add(
                Rider(
                    id=rid,
                    user_id=uid,
                    name=f"Eval Rider {i + 1}",
                    capacity=payload.rider_capacity,
                    active_load=0,
                    is_active=True,
                )
            )
            token = create_access_token(rid, Role.RIDER.value, extra_claims={"uid": uid})
            riders_out.append(EvalRiderActor(id=rid, token=token, capacity=payload.rider_capacity))

        for i, uid, rest_id in rest_specs:
            offset = (i % 5) * 0.00025
            session.add(
                Restaurant(
                    id=rest_id,
                    owner_user_id=uid,
                    name=f"Eval Kitchen {i + 1}",
                    lat=round(base_lat + offset, 6),
                    lng=round(base_lng + offset, 6),
                )
            )
            token = create_access_token(rest_id, Role.RESTAURANT.value, extra_claims={"uid": uid})
            restaurants_out.append(EvalSimpleActor(id=rest_id, token=token))

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
