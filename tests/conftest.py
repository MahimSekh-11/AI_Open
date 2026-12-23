from __future__ import annotations

import os
import tempfile
from typing import AsyncIterator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.db import Database, set_db
from app.main import create_app
from app.services.dispatch import DispatchEngine, set_dispatch_engine
from app.services.store import RealtimeStore, set_store


@pytest_asyncio.fixture
async def test_env() -> AsyncIterator[dict]:
    """Spin up a completely isolated Tomato Live instance per test."""
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = os.path.join(tmpdir, "test.db").replace("\\", "/")
        os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{db_path}"
        os.environ["REDIS_URL"] = ""  # Deterministic isolated in-memory backend for unit/race tests
        os.environ["ENABLE_EVAL_HOOKS"] = "true"
        os.environ["PAYMENT_WEBHOOK_SECRET"] = "whsec_aiopen_r2_test"
        os.environ["ENABLE_RATE_LIMIT"] = "false"  # Enabled explicitly in bonus test
        os.environ["DISPATCH_POLL_INTERVAL_SECONDS"] = "0.15"
        os.environ["DISPATCH_WORKER_CONCURRENCY"] = "4"
        os.environ["OFFER_TTL_SECONDS"] = "30"
        os.environ["RIDER_OFFLINE_SECONDS"] = "60"
        os.environ["ENABLE_BATCHING"] = "true"
        os.environ["ENABLE_SURGE"] = "true"
        os.environ["OPENAI_API_KEY"] = ""
        os.environ["GEMINI_API_KEY"] = ""
        get_settings.cache_clear()

        db = Database(f"sqlite+aiosqlite:///{db_path}")
        store = RealtimeStore(redis_url="", offline_seconds=60)
        engine = DispatchEngine(db=db, store=store)

        set_db(db)
        set_store(store)
        set_dispatch_engine(engine)

        await db.init_schema()
        await store.connect()
        await engine.start()

        app = create_app()
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield {
                "app": app,
                "client": client,
                "db": db,
                "store": store,
                "engine": engine,
            }

        await engine.stop()
        await store.close()
        await db.dispose()
        get_settings.cache_clear()
