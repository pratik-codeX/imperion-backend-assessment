import logging
import uuid
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import httpx
from pydantic import ValidationError
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.config import settings
from app.core.logging import log_event
from app.core.security import compute_payload_hash
from app.database import set_tenant_context
from app.models import Lead, OutboxEvent, Tenant
from app.schemas.webhook import LeadWebhookPayload

logger = logging.getLogger(__name__)


def normalize_legacy_payload(raw_payload: dict[str, Any]) -> LeadWebhookPayload:
    """Validate and normalize an untrusted legacy webhook dictionary."""
    try:
        return LeadWebhookPayload.model_validate(raw_payload)
    except ValidationError as exc:
        raise ValueError(
            "Payload must include valid external_lead_id and email"
        ) from exc


def build_legacy_crm_payload(
    *,
    lead: Lead,
    note_contents: list[str],
    correlation_id: str,
) -> dict[str, Any]:
    """Construct deterministic CRM payload from persisted lead and eager-loaded notes."""
    return {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "tenant_id": str(lead.tenant_id),
        "name": lead.name,
        "company": lead.company,
        "email": lead.email,
        "message": lead.message,
        "source_metadata": lead.source_metadata,
        "notes": note_contents,
        "correlation_id": correlation_id,
    }


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
    *,
    dispatch_immediately: bool = False,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Safely parse, persist under tenant RLS + outbox, and optionally async-forward to CRM.

    Fixes legacy defects:
    - Enforces SET LOCAL app.current_tenant_id and tenant_id scoping (no cross-tenant lookup).
    - Uses atomic INSERT ... ON CONFLICT DO NOTHING (no check-then-insert race).
    - Eager-loads Lead.notes via selectinload before commit (prevents MissingGreenlet).
    - Persists durable CRM_DELIVERY OutboxEvent atomically with deterministic X-Delivery-ID.
    - Uses non-blocking httpx.AsyncClient instead of synchronous requests.post.
    - Never reports forwarded=True when CRM delivery fails or is only queued.
    """
    payload = normalize_legacy_payload(raw_payload)
    payload_hash = compute_payload_hash(payload.canonical_dict())
    corr = (correlation_id or "").strip() or str(uuid.uuid4())

    if not session.in_transaction():
        await session.begin()

    await set_tenant_context(session, tenant_id)

    tenant = (
        await session.execute(select(Tenant).where(Tenant.id == tenant_id))
    ).scalar_one_or_none()
    if tenant is None:
        raise ValueError(f"Unknown tenant: {tenant_id}")

    target_crm_url = tenant.crm_webhook_url or settings.MOCK_CRM_URL

    insert_stmt = (
        pg_insert(Lead)
        .values(
            tenant_id=tenant_id,
            external_lead_id=payload.external_lead_id,
            payload_hash=payload_hash,
            name=payload.name,
            company=payload.company,
            email=payload.email,
            message=payload.message,
            source_metadata=payload.source_metadata,
            correlation_id=corr,
            status="INGESTED",
        )
        .on_conflict_do_nothing(constraint="uq_leads_tenant_external_id")
        .returning(Lead.id)
    )
    inserted_id = (await session.execute(insert_stmt)).scalar_one_or_none()

    lead = (
        await session.execute(
            select(Lead)
            .options(selectinload(Lead.notes))
            .where(
                Lead.tenant_id == tenant_id,
                Lead.external_lead_id == payload.external_lead_id,
            )
        )
    ).scalar_one()

    if inserted_id is None and lead.payload_hash and lead.payload_hash != payload_hash:
        raise ValueError("Conflicting payload for existing external_lead_id")

    note_contents = [note.content for note in lead.notes]
    delivery_id = f"dlv_{tenant_id}_{lead.id}"
    outbound_payload = build_legacy_crm_payload(
        lead=lead,
        note_contents=note_contents,
        correlation_id=corr,
    )

    outbox_stmt = (
        pg_insert(OutboxEvent)
        .values(
            tenant_id=tenant_id,
            lead_id=lead.id,
            delivery_id=delivery_id,
            event_type="CRM_DELIVERY",
            target_url=target_crm_url,
            payload=outbound_payload,
            correlation_id=corr,
            status="DISPATCH_PENDING",
        )
        .on_conflict_do_nothing(index_elements=["delivery_id"])
    )
    await session.execute(outbox_stmt)
    await session.commit()

    lead_id_str = str(lead.id)

    if not dispatch_immediately:
        log_event(
            logger,
            logging.INFO,
            "legacy_processor.outbox_queued",
            correlation_id=corr,
            tenant_id=tenant_id,
            lead_id=lead_id_str,
            delivery_id=delivery_id,
        )
        return {
            "lead_id": lead_id_str,
            "external_lead_id": payload.external_lead_id,
            "delivery_id": delivery_id,
            "queued": True,
            "forwarded": False,
            "crm_response": None,
        }

    headers = {
        "Content-Type": "application/json",
        "X-Delivery-ID": delivery_id,
        "X-Correlation-ID": corr,
    }
    timeout = httpx.Timeout(settings.CRM_HTTP_TIMEOUT_SECONDS)

    crm_response: dict[str, Any] | None = None
    forwarded = False
    error_detail: str | None = None

    try:
        if http_client is not None:
            response = await http_client.post(
                target_crm_url, json=outbound_payload, headers=headers, timeout=timeout
            )
        else:
            async with httpx.AsyncClient(timeout=timeout) as client:
                response = await client.post(
                    target_crm_url, json=outbound_payload, headers=headers
                )
        response.raise_for_status()
        crm_response = response.json()
        forwarded = True
    except (httpx.HTTPError, ValueError) as exc:
        error_detail = type(exc).__name__
        log_event(
            logger,
            logging.WARNING,
            "legacy_processor.crm_forward_failed",
            correlation_id=corr,
            tenant_id=tenant_id,
            lead_id=lead_id_str,
            delivery_id=delivery_id,
            error_type=error_detail,
        )

    now = datetime.now(timezone.utc)
    async with session.begin():
        await set_tenant_context(session, tenant_id)
        if forwarded:
            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.delivery_id == delivery_id)
                .values(
                    status="DISPATCHED",
                    attempts=OutboxEvent.attempts + 1,
                    last_http_status=200,
                    last_error=None,
                    dispatched_at=now,
                    updated_at=now,
                )
            )
            await session.execute(
                update(Lead)
                .where(Lead.id == lead.id)
                .values(status="DISPATCHED", updated_at=now)
            )
        else:
            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.delivery_id == delivery_id)
                .values(
                    status="DISPATCH_PENDING",
                    attempts=OutboxEvent.attempts + 1,
                    last_error=error_detail,
                    updated_at=now,
                )
            )

    return {
        "lead_id": lead_id_str,
        "external_lead_id": payload.external_lead_id,
        "delivery_id": delivery_id,
        "queued": True,
        "forwarded": forwarded,
        "crm_response": crm_response,
    }
