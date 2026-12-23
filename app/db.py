from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator

from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.config import get_settings


def utcnow() -> datetime:
    """Return timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def as_utc(dt: datetime | None) -> datetime | None:
    """Normalize SQLite naive timestamps back to UTC-aware datetimes."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_utc(dt: datetime | None) -> str | None:
    normalized = as_utc(dt)
    if normalized is None:
        return None
    return normalized.isoformat().replace("+00:00", "Z")


class Base(DeclarativeBase):
    pass


class Database:
    def __init__(self, database_url: str | None = None) -> None:
        settings = get_settings()
        self.database_url = database_url or settings.database_url
        self.is_sqlite = self.database_url.startswith("sqlite")
        connect_args = {"timeout": 30} if self.is_sqlite else {}
        pool_kwargs = {}
        if ":memory:" not in self.database_url:
            pool_kwargs = {"pool_size": 20, "max_overflow": 40, "pool_pre_ping": not self.is_sqlite}

        self.engine: AsyncEngine = create_async_engine(
            self.database_url,
            echo=False,
            future=True,
            connect_args=connect_args,
            **pool_kwargs,
        )

        if self.is_sqlite:
            @event.listens_for(self.engine.sync_engine, "connect")
            def _configure_sqlite(dbapi_conn, _connection_record):
                cursor = dbapi_conn.cursor()
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.execute("PRAGMA synchronous=NORMAL")
                cursor.execute("PRAGMA busy_timeout=15000")
                cursor.execute("PRAGMA foreign_keys=ON")
                cursor.close()

        self.session_factory = async_sessionmaker(
            self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
        # SQLite permits one writer at a time; serializing write blocks avoids
        # SQLITE_BUSY under massive parallel asyncio tests while Postgres uses
        # full MVCC + row locks + atomic CAS statements natively.
        self._sqlite_write_lock = asyncio.Lock()

    async def init_schema(self) -> None:
        from app import models  # noqa: F401

        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def dispose(self) -> None:
        await self.engine.dispose()

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        async with self.session_factory() as session:
            yield session

    @asynccontextmanager
    async def write_tx(self) -> AsyncIterator[AsyncSession]:
        if self.is_sqlite:
            async with self._sqlite_write_lock:
                async with self.session_factory() as session:
                    try:
                        yield session
                        await session.commit()
                    except Exception:
                        await session.rollback()
                        raise
        else:
            async with self.session_factory() as session:
                try:
                    yield session
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise


_default_db: Database | None = None


def get_db() -> Database:
    global _default_db
    if _default_db is None:
        _default_db = Database()
    return _default_db


def set_db(db: Database) -> None:
    global _default_db
    _default_db = db
