import logging
import time

from fastapi import Depends, Header, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.core.logging import get_current_correlation_id, log_event
from app.core.security import verify_api_request_signature
from app.database import db_transaction, get_session_factory
from app.models import Tenant

logger = logging.getLogger(__name__)


async def get_authenticated_tenant(
    request: Request,
    x_imperion_tenant: str | None = Header(default=None, alias="X-Imperion-Tenant"),
    x_imperion_timestamp: str | None = Header(default=None, alias="X-Imperion-Timestamp"),
    x_imperion_signature: str | None = Header(default=None, alias="X-Imperion-Signature"),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> Tenant:
    """Authenticate tenant-scoped API requests via HMAC over method, path, query, timestamp, and body."""
    raw_body = await request.body()
    tenant_slug = (x_imperion_tenant or "").strip()

    tenant: Tenant | None = None
    if tenant_slug:
        async with db_transaction(session_factory) as session:
            tenant = (
                await session.execute(select(Tenant).where(Tenant.slug == tenant_slug))
            ).scalar_one_or_none()

    secret = tenant.webhook_secret if tenant is not None else None
    is_valid = verify_api_request_signature(
        method=request.method,
        path=request.url.path,
        query=request.url.query,
        timestamp_header=x_imperion_timestamp,
        raw_body=raw_body,
        secret=secret,
        signature_header=x_imperion_signature,
        now_epoch=int(time.time()),
        tolerance_seconds=settings.API_HMAC_TOLERANCE_SECONDS,
    )
    if not is_valid or tenant is None:
        log_event(
            logger,
            logging.WARNING,
            "api.tenant_auth_failed",
            correlation_id=get_current_correlation_id(),
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing tenant authentication",
        )
    return tenant
