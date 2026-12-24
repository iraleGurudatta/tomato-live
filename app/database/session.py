"""Async (FastAPI) and sync (Celery/Alembic) SQLAlchemy 2.0 engine and session management."""

import logging
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings

logger = logging.getLogger(__name__)

_async_engine: AsyncEngine | None = None
_async_session_factory: async_sessionmaker[AsyncSession] | None = None

_sync_engine: Engine | None = None
_sync_session_factory: sessionmaker[Session] | None = None


def init_async_db(settings: Settings) -> AsyncEngine:
    """Initialize the async SQLAlchemy engine and session factory for FastAPI."""
    global _async_engine, _async_session_factory
    if _async_engine is None:
        _async_engine = create_async_engine(
            settings.database_url_async,
            echo=settings.db_echo,
            pool_pre_ping=True,
            pool_size=settings.db_pool_size,
            max_overflow=settings.db_max_overflow,
        )
        _async_session_factory = async_sessionmaker(
            bind=_async_engine,
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
    return _async_engine


def get_async_engine() -> AsyncEngine:
    """Return the initialized async engine."""
    if _async_engine is None:
        raise RuntimeError("Async database engine has not been initialized.")
    return _async_engine


async def close_async_db() -> None:
    """Dispose the async SQLAlchemy engine pool on application shutdown."""
    global _async_engine, _async_session_factory
    if _async_engine is not None:
        await _async_engine.dispose()
    _async_engine = None
    _async_session_factory = None


async def get_async_session() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency yielding an async database session with clean teardown."""
    if _async_session_factory is None:
        raise RuntimeError("Async database session factory has not been initialized.")
    async with _async_session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


@asynccontextmanager
async def async_session_scope() -> AsyncGenerator[AsyncSession, None]:
    """Short-lived async session context manager (safe for long-lived SSE streams)."""
    if _async_session_factory is None:
        raise RuntimeError("Async database session factory has not been initialized.")
    async with _async_session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


async def check_async_db_health() -> bool:
    """Execute a lightweight connectivity check against PostgreSQL."""
    if _async_engine is None:
        return False
    try:
        async with _async_engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except (SQLAlchemyError, OSError):
        logger.warning("PostgreSQL readiness check failed")
        return False


def init_sync_db(settings: Settings) -> Engine:
    """Initialize the synchronous SQLAlchemy engine for Celery workers."""
    global _sync_engine, _sync_session_factory
    if _sync_engine is None:
        _sync_engine = create_engine(
            settings.database_url_sync,
            echo=settings.db_echo,
            pool_pre_ping=True,
            pool_size=settings.db_pool_size,
            max_overflow=settings.db_max_overflow,
        )
        _sync_session_factory = sessionmaker(
            bind=_sync_engine,
            class_=Session,
            expire_on_commit=False,
            autoflush=False,
        )
    return _sync_engine


def close_sync_db() -> None:
    """Dispose the synchronous SQLAlchemy engine pool."""
    global _sync_engine, _sync_session_factory
    if _sync_engine is not None:
        _sync_engine.dispose()
    _sync_engine = None
    _sync_session_factory = None


@contextmanager
def sync_session_scope(settings: Settings) -> Generator[Session, None, None]:
    """Context manager yielding a synchronous session for Celery background tasks."""
    if _sync_session_factory is None:
        init_sync_db(settings)
    assert _sync_session_factory is not None
    session = _sync_session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def check_sync_db_health(settings: Settings) -> bool:
    """Verify synchronous PostgreSQL connectivity (used by Celery/integration checks)."""
    try:
        engine = _sync_engine if _sync_engine is not None else init_sync_db(settings)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except (SQLAlchemyError, OSError):
        logger.warning("Synchronous PostgreSQL connectivity check failed")
        return False
