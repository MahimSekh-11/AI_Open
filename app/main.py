from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app import __version__
from app.api import auth, eval_hooks, ops, orders, payments, riders, support, ws
from app.config import get_settings
from app.db import get_db
from app.errors import build_error_response, register_exception_handlers
from app.services.dispatch import get_dispatch_engine
from app.services.store import get_store

STATIC_DIR = Path(__file__).parent / "static"

logging.basicConfig(
    level=getattr(logging, get_settings().log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("tomato.app")


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    db = get_db()
    store = get_store()
    engine = get_dispatch_engine()

    await db.init_schema()
    await store.connect()
    await engine.start()

    logger.info(
        "%s v%s started | env=%s | store=%s | db=%s | eval_hooks=%s",
        settings.app_name,
        __version__,
        settings.environment,
        store.backend_name,
        "sqlite" if db.is_sqlite else "postgres",
        settings.enable_eval_hooks,
    )
    yield
    await engine.stop()
    await store.close()
    await db.dispose()


def create_app() -> FastAPI:
    settings = get_settings()

    app = FastAPI(
        title="Tomato Live API",
        version=__version__,
        description=(
            "High-concurrency order dispatch, real-time tracking, HMAC-verified payments, "
            "and grounded AI support backend for Tomato Live.\n\n"
            "### Realtime Channels\n"
            "- **SSE**: `GET /api/orders/{order_id}/track` (`Authorization: Bearer <token>` or `?token=<jwt>`)\n"
            "- **WebSocket**: `WS /ws/orders/{order_id}/track?token=<jwt>`\n\n"
            "### Bonus Features Active\n"
            "- Route batching (up to 2 compatible orders per rider)\n"
            "- Dynamic surge-aware pricing & dispatch scoring\n"
            "- Sliding-window rate limiting with standard `X-RateLimit-*` headers"
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    # CORS
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["X-Request-ID", "X-Idempotent-Replay", "X-RateLimit-Limit", "X-RateLimit-Remaining"],
    )

    # Request ID + latency + sliding-window rate limiting middleware (Bonus)
    @app.middleware("http")
    async def request_context_and_rate_limit(request: Request, call_next):
        req_id = request.headers.get("X-Request-ID") or f"req_{uuid.uuid4().hex[:16]}"
        request.state.request_id = req_id
        start = time.perf_counter()

        path = request.url.path
        rate_result = None
        if settings.enable_rate_limit and path.startswith("/api/") and not path.startswith("/api/eval/"):
            store = get_store()
            client_ip = request.client.host if request.client else "unknown"
            # Separate generous buckets per route class so GPS pings & normal API don't starve each other
            if path.endswith("/location"):
                bucket = f"loc:{path}:{client_ip}"
                limit = settings.rate_limit_location_per_min
            elif path.startswith("/api/auth/"):
                bucket = f"auth:{client_ip}"
                limit = settings.rate_limit_auth_per_min
            else:
                # Key by token prefix + IP so simulated actors behind one IP each get fair budget
                auth_hdr = request.headers.get("Authorization", "")
                actor_hint = auth_hdr[-16:] if len(auth_hdr) >= 16 else client_ip
                bucket = f"api:{actor_hint}"
                limit = settings.rate_limit_default_per_min

            rate_result = await store.check_rate_limit(bucket, limit=limit, window_seconds=60)
            if not rate_result.allowed:
                return build_error_response(
                    request=request,
                    status_code=429,
                    code="RATE_LIMITED",
                    message="Too many requests. Please slow down and retry shortly.",
                    details={"limit_per_min": rate_result.limit, "retry_after_seconds": rate_result.reset_seconds},
                    headers={
                        "Retry-After": str(rate_result.reset_seconds),
                        "X-RateLimit-Limit": str(rate_result.limit),
                        "X-RateLimit-Remaining": "0",
                        "X-RateLimit-Reset": str(rate_result.reset_seconds),
                    },
                )

        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        response.headers["X-Request-ID"] = req_id
        response.headers["X-Response-Time-Ms"] = f"{elapsed_ms:.1f}"
        if rate_result is not None:
            response.headers["X-RateLimit-Limit"] = str(rate_result.limit)
            response.headers["X-RateLimit-Remaining"] = str(rate_result.remaining)
            response.headers["X-RateLimit-Reset"] = str(rate_result.reset_seconds)
        return response

    # Unified error envelope handlers
    register_exception_handlers(app)

    # API routers
    app.include_router(auth.router)
    app.include_router(eval_hooks.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(ops.router)
    app.include_router(ws.router)

    # Health & Readiness
    @app.get("/health", tags=["Health"])
    async def health() -> JSONResponse:
        store = get_store()
        return JSONResponse(
            {
                "status": "ok",
                "service": settings.app_name,
                "version": __version__,
                "store_backend": store.backend_name,
                "eval_hooks_enabled": settings.enable_eval_hooks,
            }
        )

    @app.get("/ready", tags=["Health"])
    async def ready() -> JSONResponse:
        store = get_store()
        db = get_db()
        return JSONResponse(
            {
                "status": "ready",
                "database": "sqlite" if db.is_sqlite else "postgres",
                "store_backend": store.backend_name,
                "queue_depth": await store.queue_depth(),
                "online_riders": await store.count_online_riders(),
            }
        )

    # Optional Live Demo Dashboard UI
    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

        @app.get("/", include_in_schema=False)
        async def dashboard_index():
            index_file = STATIC_DIR / "index.html"
            if index_file.exists():
                return FileResponse(str(index_file))
            return JSONResponse({"service": settings.app_name, "docs": "/docs"})

    return app


app = create_app()
