from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.api.deps import actor_from_token
from app.api.orders import _can_view_order, _enrich_order
from app.db import get_db, iso_utc, utcnow
from app.errors import AppError
from app.models import Order
from app.services.store import get_store
from app.state_machine import OrderStatus, TERMINAL_STATUSES

router = APIRouter(tags=["Realtime WebSocket"])


@router.websocket("/ws/orders/{order_id}/track")
async def track_order_ws(websocket: WebSocket, order_id: str) -> None:
    """WebSocket channel for real-time order tracking and ETA updates.

    Authenticate via query param `?token=<jwt>` or `Authorization: Bearer <jwt>` header.
    """
    token = websocket.query_params.get("token")
    if not token:
        auth = websocket.headers.get("authorization")
        if auth and auth.lower().startswith("bearer "):
            token = auth.split(" ", 1)[1].strip()

    if not token:
        await websocket.close(code=4401, reason="Missing JWT token")
        return

    try:
        actor = actor_from_token(token)
    except AppError:
        await websocket.close(code=4401, reason="Invalid or expired token")
        return

    db = get_db()
    async with db.session() as session:
        order = await session.get(Order, order_id)
        if order is None:
            await websocket.close(code=4404, reason="Order not found")
            return
        if not _can_view_order(actor, order):
            await websocket.close(code=4403, reason="Forbidden")
            return
        snapshot = await _enrich_order(session, order)

    await websocket.accept()
    await websocket.send_text(
        json.dumps(
            {
                "event": "snapshot",
                "order_id": order_id,
                "timestamp": iso_utc(utcnow()),
                "data": snapshot,
            }
        )
    )

    if OrderStatus(snapshot["status"]) in TERMINAL_STATUSES:
        await websocket.close(code=1000)
        return

    store = get_store()

    async def _forward_events() -> None:
        async for msg in store.subscribe_order_events(order_id, keepalive_seconds=15.0):
            if msg is None:
                await websocket.send_text(
                    json.dumps({"event": "keepalive", "timestamp": iso_utc(utcnow())})
                )
                continue
            await websocket.send_text(json.dumps(msg))
            if msg.get("event") == "status.changed":
                if (msg.get("data") or {}).get("status") in (
                    OrderStatus.DELIVERED.value,
                    OrderStatus.CANCELLED.value,
                ):
                    break

    forward_task = asyncio.create_task(_forward_events())
    try:
        while not forward_task.done():
            receive_task = asyncio.create_task(websocket.receive_text())
            done, pending = await asyncio.wait(
                {forward_task, receive_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                if p is receive_task:
                    p.cancel()
            if receive_task in done:
                try:
                    msg_text = receive_task.result()
                    if msg_text.strip().lower() == "ping":
                        await websocket.send_text(
                            json.dumps({"event": "pong", "timestamp": iso_utc(utcnow())})
                        )
                except WebSocketDisconnect:
                    break
    except WebSocketDisconnect:
        pass
    finally:
        forward_task.cancel()
        try:
            await forward_task
        except (asyncio.CancelledError, Exception):
            pass
