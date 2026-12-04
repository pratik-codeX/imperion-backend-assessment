from typing import Any

from celery import Celery
from fastapi import APIRouter, Depends, Response, status
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.database import get_session_factory
from app.services.readiness import evaluate_readiness
from app.workers.celery_app import celery_app

router = APIRouter(tags=["health"])


def get_readiness_redis_url() -> str:
    return settings.effective_celery_broker_url


def get_readiness_celery_app() -> Celery:
    return celery_app


@router.get("/health/ready")
async def readiness(
    response: Response,
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    redis_url: str = Depends(get_readiness_redis_url),
    target_celery_app: Celery = Depends(get_readiness_celery_app),
) -> dict[str, Any]:
    """Deep readiness endpoint verifying PostgreSQL, Redis, and active Celery worker."""
    is_ready, body = await evaluate_readiness(
        session_factory=session_factory,
        redis_url=redis_url,
        target_celery_app=target_celery_app,
    )
    response.status_code = (
        status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return body
