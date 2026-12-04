import asyncio
import logging
from typing import Any

import redis.asyncio as aioredis
from celery import Celery
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


async def check_postgres(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    timeout_seconds: float = 2.0,
) -> tuple[bool, str]:
    """Actively verify PostgreSQL connectivity with a bounded timeout."""
    async def _probe() -> None:
        async with session_factory() as session:
            await session.execute(text("SELECT 1"))

    try:
        await asyncio.wait_for(_probe(), timeout=timeout_seconds)
        return True, "ok"
    except Exception as exc:
        logger.warning("readiness.postgres_failed error_type=%s", type(exc).__name__)
        return False, f"unavailable:{type(exc).__name__}"


async def check_redis(
    redis_url: str,
    *,
    timeout_seconds: float = 2.0,
) -> tuple[bool, str]:
    """Actively verify Redis connectivity via PING with a bounded timeout."""
    client = aioredis.from_url(
        redis_url,
        socket_connect_timeout=timeout_seconds,
        socket_timeout=timeout_seconds,
    )
    try:
        pong = await asyncio.wait_for(client.ping(), timeout=timeout_seconds)
        return (True, "ok") if pong else (False, "unexpected_ping_response")
    except Exception as exc:
        logger.warning("readiness.redis_failed error_type=%s", type(exc).__name__)
        return False, f"unavailable:{type(exc).__name__}"
    finally:
        await client.aclose()


async def check_celery_worker(
    target_celery_app: Celery,
    *,
    timeout_seconds: float = 1.5,
) -> tuple[bool, str, int]:
    """Actively verify at least one responsive Celery worker via control.ping."""
    def _ping_workers() -> list[dict[str, Any]]:
        replies = target_celery_app.control.ping(timeout=timeout_seconds)
        return replies or []

    try:
        replies = await asyncio.wait_for(
            asyncio.to_thread(_ping_workers),
            timeout=timeout_seconds + 1.0,
        )
        worker_count = len(replies)
        if worker_count > 0:
            return True, "ok", worker_count
        return False, "no_workers_responding", 0
    except Exception as exc:
        logger.warning("readiness.celery_failed error_type=%s", type(exc).__name__)
        return False, f"unavailable:{type(exc).__name__}", 0


async def evaluate_readiness(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    redis_url: str | None = None,
    target_celery_app: Celery | None = None,
) -> tuple[bool, dict[str, Any]]:
    """Run all dependency readiness probes concurrently and return structured status."""
    effective_redis = redis_url or settings.effective_celery_broker_url
    effective_celery = target_celery_app or celery_app

    (pg_ok, pg_detail), (redis_ok, redis_detail), (celery_ok, celery_detail, worker_count) = (
        await asyncio.gather(
            check_postgres(session_factory),
            check_redis(effective_redis),
            check_celery_worker(effective_celery),
        )
    )

    all_ok = pg_ok and redis_ok and celery_ok
    payload = {
        "status": "ready" if all_ok else "not_ready",
        "checks": {
            "postgres": pg_detail,
            "redis": redis_detail,
            "celery_worker": celery_detail,
        },
        "responsive_workers": worker_count,
    }
    return all_ok, payload
