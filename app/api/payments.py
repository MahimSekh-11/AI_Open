from __future__ import annotations

import json
from typing import Any, Dict

from fastapi import APIRouter, Header, Request
from pydantic import ValidationError
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from app.db import get_db, utcnow
from app.errors import AppError
from app.models import Order, PaymentWebhookEvent
from app.schemas import PaymentWebhookRequest
from app.security import sha256_hex, verify_webhook_signature
from app.services.realtime import emit_order_event, record_order_event
from app.state_machine import PaymentStatus

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
) -> Dict[str, Any]:
    """Signed payment provider webhook.

    Verifies exact raw body HMAC-SHA256 signature and timestamp tolerance window:
      X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
    Processes event IDs idempotently and marks the order PAID (without auto-accepting).
    """
    raw_body = await request.body()
    # 1) Verify HMAC-SHA256 signature & replay tolerance on raw bytes
    verify_webhook_signature(x_signature, raw_body)

    # 2) Parse and validate JSON payload
    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookRequest.model_validate(raw_json)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError("INVALID_JSON", f"Malformed webhook JSON: {exc}", status_code=400)
    except ValidationError as exc:
        raise AppError(
            "VALIDATION_ERROR",
            "Invalid webhook payload schema",
            status_code=422,
            details={"errors": exc.errors()},
        )

    payload_hash = sha256_hex(raw_body)
    db = get_db()
    order_id = payload.data.order_id
    amount = round(float(payload.data.amount), 2)
    emit_event = False
    event_name = payload.type

    try:
        async with db.write_tx() as session:
            # 3) Idempotency check by unique event_id
            existing_event = await session.get(PaymentWebhookEvent, payload.id)
            if existing_event is not None:
                return {
                    "status": "duplicate",
                    "event_id": payload.id,
                    "order_id": existing_event.order_id,
                    "idempotent_replay": True,
                }

            order = await session.get(Order, order_id)
            if order is None:
                raise AppError(
                    "ORDER_NOT_FOUND",
                    f"Order '{order_id}' referenced by webhook does not exist",
                    status_code=404,
                )

            now = utcnow()
            if payload.type == "payment.succeeded":
                if abs(round(float(order.total), 2) - amount) > 0.01:
                    raise AppError(
                        "PAYMENT_AMOUNT_MISMATCH",
                        f"Payment amount {amount:.2f} does not match order total {float(order.total):.2f}",
                        status_code=400,
                        details={
                            "expected_amount": round(float(order.total), 2),
                            "received_amount": amount,
                        },
                    )

                session.add(
                    PaymentWebhookEvent(
                        event_id=payload.id,
                        event_type=payload.type,
                        order_id=order_id,
                        amount=amount,
                        payload_hash=payload_hash,
                        processed_status="PROCESSED",
                        received_at=now,
                    )
                )

                # Mark order PAID (only if not already PAID)
                upd = await session.execute(
                    update(Order)
                    .where(Order.id == order_id, Order.payment_status != PaymentStatus.PAID.value)
                    .values(
                        payment_status=PaymentStatus.PAID.value,
                        payment_ref=payload.id,
                        paid_at=now,
                        updated_at=now,
                    )
                )
                if upd.rowcount == 1:
                    await record_order_event(
                        session,
                        order_id=order_id,
                        event_type="payment.succeeded",
                        actor_id="payment_gateway",
                        actor_role="system",
                        payload={"event_id": payload.id, "amount": amount},
                    )
                    emit_event = True

            elif payload.type == "payment.failed":
                session.add(
                    PaymentWebhookEvent(
                        event_id=payload.id,
                        event_type=payload.type,
                        order_id=order_id,
                        amount=amount,
                        payload_hash=payload_hash,
                        processed_status="PROCESSED",
                        received_at=now,
                    )
                )
                await session.execute(
                    update(Order)
                    .where(Order.id == order_id, Order.payment_status == PaymentStatus.PENDING.value)
                    .values(
                        payment_status=PaymentStatus.FAILED.value,
                        updated_at=now,
                    )
                )
                await record_order_event(
                    session,
                    order_id=order_id,
                    event_type="payment.failed",
                    actor_id="payment_gateway",
                    actor_role="system",
                    payload={
                        "event_id": payload.id,
                        "reason": payload.data.failure_reason,
                    },
                )
                emit_event = True
            else:
                session.add(
                    PaymentWebhookEvent(
                        event_id=payload.id,
                        event_type=payload.type,
                        order_id=order_id,
                        amount=amount,
                        payload_hash=payload_hash,
                        processed_status="IGNORED",
                        received_at=now,
                    )
                )
                return {
                    "status": "ignored",
                    "event_id": payload.id,
                    "type": payload.type,
                }
    except IntegrityError:
        return {
            "status": "duplicate",
            "event_id": payload.id,
            "order_id": order_id,
            "idempotent_replay": True,
        }

    if emit_event:
        await emit_order_event(
            order_id,
            event_name,
            {"event_id": payload.id, "amount": amount, "order_id": order_id},
        )

    return {
        "status": "processed",
        "event_id": payload.id,
        "type": payload.type,
        "order_id": order_id,
        "payment_status": (
            PaymentStatus.PAID.value
            if payload.type == "payment.succeeded"
            else PaymentStatus.FAILED.value
        ),
        "idempotent_replay": False,
    }
