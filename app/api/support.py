from __future__ import annotations

from typing import Any, Dict

from fastapi import APIRouter, Depends

from app.api.deps import CurrentActor, get_current_actor
from app.db import get_db
from app.errors import AppError
from app.models import Order
from app.schemas import SupportAskRequest
from app.services.ai_support import answer_support_question
from app.state_machine import Role

router = APIRouter(prefix="/api/support", tags=["AI Support"])


@router.post("/ask")
async def support_ask(
    payload: SupportAskRequest,
    actor: CurrentActor = Depends(get_current_actor),
) -> Dict[str, Any]:
    """Grounded AI support endpoint answering order status & delay questions via tool calls.

    Never invents a status or ETA: every fact comes directly from real tool calls against
    the order database, hot GEO store, and dispatch offer log. Also classifies delay reasons
    for operations triage.
    """
    db = get_db()
    async with db.write_tx() as session:
        order = await session.get(Order, payload.order_id)
        if order is None:
            raise AppError("ORDER_NOT_FOUND", "Order not found", status_code=404)

        allowed = (
            actor.role == Role.ADMIN
            or (actor.role == Role.CUSTOMER and order.customer_id == actor.actor_id)
            or (actor.role == Role.RESTAURANT and order.restaurant_id == actor.actor_id)
            or (actor.role == Role.RIDER and order.rider_id == actor.actor_id)
        )
        if not allowed:
            raise AppError(
                "FORBIDDEN",
                "You do not have permission to query support for this order",
                status_code=403,
            )

        return await answer_support_question(session, order, payload.question or "")
