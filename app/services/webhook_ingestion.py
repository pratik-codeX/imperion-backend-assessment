import logging
from dataclasses import dataclass
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.core.logging import get_current_correlation_id, log_event
from app.core.security import compute_payload_hash, verify_webhook_signature
from app.database import db_transaction, tenant_transaction
from app.models import Lead, OutboxEvent, Tenant
from app.schemas.webhook import LeadWebhookPayload

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IngestionResult:
    lead_id: UUID
    external_lead_id: str
    status: str
    duplicate: bool
    enqueue_intent_created: bool
    correlation_id: str


async def authenticate_webhook_tenant(
    *,
    tenant_slug: str,
    raw_body: bytes,
    signature_header: str | None,
    session_factory: async_sessionmaker[AsyncSession],
) -> Tenant:
    """Resolve tenant by slug and verify raw-body HMAC signature uniformly."""
    async with db_transaction(session_factory) as session:
        tenant = (
            await session.execute(select(Tenant).where(Tenant.slug == tenant_slug))
        ).scalar_one_or_none()

    secret = tenant.webhook_secret if tenant is not None else None
    if not verify_webhook_signature(raw_body, secret, signature_header) or tenant is None:
        log_event(
            logger,
            logging.WARNING,
            "webhook.auth_failed",
            correlation_id=get_current_correlation_id(),
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing webhook signature",
        )
    return tenant


async def ingest_webhook_lead(
    *,
    tenant: Tenant,
    payload: LeadWebhookPayload,
    idempotency_key: str | None,
    correlation_id: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> IngestionResult:
    """Atomically persist a webhook lead and qualification enqueue intent under tenant RLS."""
    normalized_idem_key = idempotency_key.strip() if idempotency_key else None
    if normalized_idem_key == "":
        normalized_idem_key = None

    payload_hash = compute_payload_hash(payload.canonical_dict())

    async with tenant_transaction(tenant.id, session_factory) as session:
        insert_stmt = (
            pg_insert(Lead)
            .values(
                tenant_id=tenant.id,
                external_lead_id=payload.external_lead_id,
                idempotency_key=normalized_idem_key,
                payload_hash=payload_hash,
                name=payload.name,
                company=payload.company,
                email=payload.email,
                message=payload.message,
                source_metadata=payload.source_metadata,
                correlation_id=correlation_id,
                status="INGESTED",
            )
            .on_conflict_do_nothing()
            .returning(Lead.id, Lead.status)
        )
        inserted_row = (await session.execute(insert_stmt)).one_or_none()

        if inserted_row is not None:
            lead_id, lead_status = inserted_row
            outbox_intent = OutboxEvent(
                tenant_id=tenant.id,
                lead_id=lead_id,
                delivery_id=f"qualify:{tenant.id}:{lead_id}",
                event_type="LEAD_QUALIFICATION_REQUESTED",
                target_url=settings.MOCK_LLM_URL,
                payload={
                    "event_type": "LEAD_QUALIFICATION_REQUESTED",
                    "lead_id": str(lead_id),
                    "tenant_id": str(tenant.id),
                    "correlation_id": correlation_id,
                },
                correlation_id=correlation_id,
                status="DISPATCH_PENDING",
            )
            session.add(outbox_intent)
            await session.flush()

            log_event(
                logger,
                logging.INFO,
                "webhook.lead_ingested",
                correlation_id=correlation_id,
                tenant_id=tenant.id,
                lead_id=lead_id,
            )
            return IngestionResult(
                lead_id=lead_id,
                external_lead_id=payload.external_lead_id,
                status=lead_status,
                duplicate=False,
                enqueue_intent_created=True,
                correlation_id=correlation_id,
            )

        existing: Lead | None = None
        if normalized_idem_key is not None:
            existing_by_key = (
                await session.execute(
                    select(Lead).where(
                        Lead.tenant_id == tenant.id,
                        Lead.idempotency_key == normalized_idem_key,
                    )
                )
            ).scalar_one_or_none()
            if existing_by_key is not None:
                if (
                    existing_by_key.external_lead_id != payload.external_lead_id
                    or existing_by_key.payload_hash != payload_hash
                ):
                    log_event(
                        logger,
                        logging.WARNING,
                        "webhook.idempotency_conflict",
                        correlation_id=correlation_id,
                        tenant_id=tenant.id,
                        lead_id=existing_by_key.id,
                    )
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail="Idempotency key reused with conflicting payload",
                    )
                existing = existing_by_key

        if existing is None:
            existing_by_ext = (
                await session.execute(
                    select(Lead).where(
                        Lead.tenant_id == tenant.id,
                        Lead.external_lead_id == payload.external_lead_id,
                    )
                )
            ).scalar_one_or_none()
            if existing_by_ext is None:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Conflicting lead ingestion state",
                )
            if existing_by_ext.payload_hash != payload_hash:
                log_event(
                    logger,
                    logging.WARNING,
                    "webhook.payload_conflict",
                    correlation_id=correlation_id,
                    tenant_id=tenant.id,
                    lead_id=existing_by_ext.id,
                )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Lead external_lead_id reused with conflicting payload",
                )
            existing = existing_by_ext

        log_event(
            logger,
            logging.INFO,
            "webhook.lead_duplicate",
            correlation_id=correlation_id,
            tenant_id=tenant.id,
            lead_id=existing.id,
        )
        return IngestionResult(
            lead_id=existing.id,
            external_lead_id=existing.external_lead_id,
            status=existing.status,
            duplicate=True,
            enqueue_intent_created=False,
            correlation_id=correlation_id,
        )
