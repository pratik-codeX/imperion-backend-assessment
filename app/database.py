from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.config import settings

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def build_engine(
    database_url: str,
    *,
    pool_size: int = 10,
    max_overflow: int = 10,
    echo: bool = False,
) -> AsyncEngine:
    """Create an async SQLAlchemy 2.0 engine configured for pooled connections."""
    if not database_url:
        raise RuntimeError("DATABASE_URL must be configured")
    return create_async_engine(
        database_url,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_pre_ping=True,
        echo=echo,
    )


def build_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Build an async_sessionmaker bound to the given AsyncEngine."""
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


def get_engine() -> AsyncEngine:
    """Return the lazily initialized runtime AsyncEngine."""
    global _engine
    if _engine is None:
        _engine = build_engine(settings.DATABASE_URL)
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return the lazily initialized runtime async_sessionmaker."""
    global _session_factory
    if _session_factory is None:
        _session_factory = build_sessionmaker(get_engine())
    return _session_factory


async def dispose_engine() -> None:
    """Dispose the global runtime AsyncEngine and reset cached factories."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None


async def set_tenant_context(session: AsyncSession, tenant_id: UUID | str) -> None:
    """Set transaction-local PostgreSQL RLS tenant context via set_config(..., true).

    Must be called inside an active transaction; PostgreSQL automatically resets
    the setting upon COMMIT or ROLLBACK so pooled connections never leak context.
    """
    normalized = str(UUID(str(tenant_id)))
    await session.execute(
        text("SELECT set_config('app.current_tenant_id', :tenant_id, true)"),
        {"tenant_id": normalized},
    )


@asynccontextmanager
async def db_transaction(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[AsyncSession]:
    """Open an async database transaction without tenant context."""
    factory = session_factory or get_session_factory()
    async with factory() as session:
        async with session.begin():
            yield session


@asynccontextmanager
async def tenant_transaction(
    tenant_id: UUID | str,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[AsyncSession]:
    """Open an async database transaction scoped to a tenant via SET LOCAL RLS context."""
    factory = session_factory or get_session_factory()
    async with factory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)
            yield session


async def get_db_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency yielding a transaction-scoped AsyncSession (no tenant context)."""
    async with db_transaction() as session:
        yield session


@asynccontextmanager
async def worker_session_factory(
    database_url: str | None = None,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Create a NullPool engine and sessionmaker scoped to a single worker event loop."""
    url = database_url or settings.DATABASE_URL
    if not url:
        raise RuntimeError("DATABASE_URL must be configured")
    engine = create_async_engine(url, poolclass=NullPool, pool_pre_ping=True)
    factory = build_sessionmaker(engine)
    try:
        yield factory
    finally:
        await engine.dispose()
