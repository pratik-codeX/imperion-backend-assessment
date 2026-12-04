import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import httpx
import redis.asyncio as aioredis
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from app.config import Settings, settings
from app.core.logging import log_event
from app.database import tenant_transaction
from app.models import Lead, OutboxEvent, QualificationResult, Tenant
from app.schemas.qualification import (
    MalformedLLMOutputError,
    PermanentLLMError,
    TransientLLMError,
)
from app.services.llm_client import (
    LLMClient,
    QualifyLeadInput,
    qualify_with_self_correction,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QualificationOutcome:
    lead_id: UUID
    tenant_id: UUID
    status: str
    skipped_duplicate: bool = False
    score: int | None = None
    tier: str | None = None
    crm_outbox_id: UUID | None = None


def _build_crm_payload(
    *,
    lead: Lead,
    notes: list[str],
    score: int,
    tier: str,
    intent_category: str,
    reasoning: str,
    correlation_id: str,
) -> dict[str, Any]:
    return {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "tenant_id": str(lead.tenant_id),
        "name": lead.name,
        "company": lead.company,
        "email": lead.email,
        "message": lead.message,
        "source_metadata": lead.source_metadata,
        "notes": notes,
        "qualification": {
            "score": score,
            "tier": tier,
            "intent_category": intent_category,
            "reasoning": reasoning,
        },
        "correlation_id": correlation_id,
    }


async def _push_dlq_notification(
    *,
    redis_url: str,
    dlq_key: str,
    payload: dict[str, Any],
) -> None:
    client = aioredis.from_url(redis_url, socket_connect_timeout=2, socket_timeout=2)
    try:
        await client.rpush(dlq_key, json.dumps(payload, separators=(",", ":")))
    except Exception as exc:
        logger.warning(
            "qualification.dlq_push_failed tenant_id=%s lead_id=%s error=%s",
            payload.get("tenant_id", ""),
            payload.get("lead_id", ""),
            type(exc).__name__,
        )
    finally:
        await client.aclose()


async def record_qualification_permanent_failure(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    error_type: str,
    error_message: str,
    attempts: int,
    raw_snippet: str = "",
    session_factory: async_sessionmaker[AsyncSession],
    app_settings: Settings | None = None,
) -> None:
    """Persist FAILED_PERMANENT diagnostics in PostgreSQL and record a Redis DLQ entry."""
    cfg = app_settings or settings
    now = datetime.now(timezone.utc)
    diagnostics = {
        "error_type": error_type,
        "error_message": error_message[:1000],
        "attempts": attempts,
        "raw_snippet": raw_snippet[:300],
        "correlation_id": correlation_id,
        "failed_at": now.isoformat(),
    }

    async with tenant_transaction(tenant_id, session_factory) as session:
        await session.execute(
            update(Lead)
            .where(Lead.id == lead_id)
            .values(
                status="FAILED_PERMANENT",
                failure_diagnostics=diagnostics,
                failed_at=now,
                updated_at=now,
            )
        )
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.delivery_id == f"qualify:{tenant_id}:{lead_id}")
            .values(
                status="DISPATCH_FAILED",
                last_error=f"{error_type}: {error_message[:500]}",
                attempts=attempts,
                locked_at=None,
                locked_by=None,
                updated_at=now,
            )
        )

    await _push_dlq_notification(
        redis_url=cfg.effective_celery_broker_url,
        dlq_key=cfg.DLQ_REDIS_KEY,
        payload={
            "lead_id": str(lead_id),
            "tenant_id": str(tenant_id),
            "correlation_id": correlation_id,
            "error_type": error_type,
            "error_message": error_message[:500],
            "attempts": attempts,
            "failed_at": now.isoformat(),
        },
    )
    logger.error(
        "qualification.failed_permanent",
        extra={
            "event": "qualification.failed_permanent",
            "correlation_id": correlation_id,
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "extra_fields": {"error_type": error_type, "attempts": attempts},
        },
    )


async def qualify_lead_for_tenant(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    session_factory: async_sessionmaker[AsyncSession],
    llm_client: LLMClient | None = None,
    http_client: httpx.AsyncClient | None = None,
    app_settings: Settings | None = None,
    current_retry_count: int = 0,
    max_transient_retries: int | None = None,
) -> QualificationOutcome:
    """Qualify a lead idempotently under tenant RLS and commit score + CRM outbox atomically."""
    cfg = app_settings or settings
    client = llm_client or LLMClient(cfg)
    max_transient = (
        cfg.LLM_MAX_TRANSIENT_RETRIES
        if max_transient_retries is None
        else max_transient_retries
    )

    # TX1: Load lead and check idempotency before calling external LLM
    async with tenant_transaction(tenant_id, session_factory) as session:
        lead = (
            await session.execute(
                select(Lead)
                .options(
                    selectinload(Lead.notes),
                    selectinload(Lead.qualification_result),
                )
                .where(Lead.id == lead_id)
            )
        ).scalar_one_or_none()

        if lead is None:
            log_event(
                logger,
                logging.WARNING,
                "qualification.lead_not_found",
                correlation_id=correlation_id,
                tenant_id=tenant_id,
                lead_id=lead_id,
            )
            return QualificationOutcome(
                lead_id=lead_id,
                tenant_id=tenant_id,
                status="NOT_FOUND",
                skipped_duplicate=True,
            )

        if lead.qualification_result is not None or lead.status in (
            "SCORED",
            "DISPATCH_PENDING",
            "DISPATCHED",
            "DISPATCH_FAILED",
            "FAILED_PERMANENT",
        ):
            now = datetime.now(timezone.utc)
            await session.execute(
                update(OutboxEvent)
                .where(
                    OutboxEvent.delivery_id == f"qualify:{tenant_id}:{lead_id}",
                    OutboxEvent.status != "DISPATCHED",
                )
                .values(status="DISPATCHED", dispatched_at=now, locked_at=None, locked_by=None)
            )
            log_event(
                logger,
                logging.INFO,
                "qualification.skipped_duplicate",
                correlation_id=correlation_id,
                tenant_id=tenant_id,
                lead_id=lead_id,
                status=lead.status,
            )
            return QualificationOutcome(
                lead_id=lead_id,
                tenant_id=tenant_id,
                status=lead.status,
                skipped_duplicate=True,
                score=lead.qualification_result.score if lead.qualification_result else None,
                tier=lead.qualification_result.tier if lead.qualification_result else None,
            )

        tenant_crm_url = (
            await session.execute(
                select(Tenant.crm_webhook_url).where(Tenant.id == tenant_id)
            )
        ).scalar_one_or_none()

        lead_input = QualifyLeadInput(
            lead_id=lead.id,
            name=lead.name,
            company=lead.company,
            email=lead.email,
            message=lead.message,
            source_metadata=dict(lead.source_metadata or {}),
        )
        lead_snapshot = lead
        note_contents = [note.content for note in lead.notes]

    # External LLM call strictly OUTSIDE any database transaction
    try:
        validated, raw_parsed, model_name, attempts_used = await qualify_with_self_correction(
            client,
            lead_input,
            max_self_corrections=cfg.LLM_MAX_SELF_CORRECTION_ATTEMPTS,
            correlation_id=correlation_id,
            http_client=http_client,
        )
    except TransientLLMError as exc:
        if current_retry_count >= max_transient:
            await record_qualification_permanent_failure(
                lead_id=lead_id,
                tenant_id=tenant_id,
                correlation_id=correlation_id,
                error_type="TransientLLMErrorExhausted",
                error_message=str(exc),
                attempts=current_retry_count + 1,
                session_factory=session_factory,
                app_settings=cfg,
            )
            return QualificationOutcome(
                lead_id=lead_id,
                tenant_id=tenant_id,
                status="FAILED_PERMANENT",
            )
        raise
    except (MalformedLLMOutputError, PermanentLLMError) as exc:
        raw_snippet = getattr(exc, "raw_snippet", "")
        attempts = (
            1 + cfg.LLM_MAX_SELF_CORRECTION_ATTEMPTS
            if isinstance(exc, MalformedLLMOutputError)
            else 1
        )
        await record_qualification_permanent_failure(
            lead_id=lead_id,
            tenant_id=tenant_id,
            correlation_id=correlation_id,
            error_type=type(exc).__name__,
            error_message=str(exc),
            attempts=attempts,
            raw_snippet=raw_snippet,
            session_factory=session_factory,
            app_settings=cfg,
        )
        return QualificationOutcome(
            lead_id=lead_id,
            tenant_id=tenant_id,
            status="FAILED_PERMANENT",
        )

    # TX2: Atomically commit QualificationResult + Lead status + CRM OutboxEvent
    crm_delivery_id = f"dlv_{tenant_id}_{lead_id}"
    target_crm_url = tenant_crm_url or cfg.MOCK_CRM_URL
    crm_payload = _build_crm_payload(
        lead=lead_snapshot,
        notes=note_contents,
        score=validated.score,
        tier=validated.tier,
        intent_category=validated.intent_category,
        reasoning=validated.reasoning,
        correlation_id=correlation_id,
    )
    now = datetime.now(timezone.utc)

    async with tenant_transaction(tenant_id, session_factory) as session:
        qual_stmt = (
            pg_insert(QualificationResult)
            .values(
                tenant_id=tenant_id,
                lead_id=lead_id,
                score=validated.score,
                tier=validated.tier,
                intent_category=validated.intent_category,
                reasoning=validated.reasoning,
                raw_response=raw_parsed,
                model_name=model_name,
            )
            .on_conflict_do_nothing(index_elements=["lead_id"])
            .returning(QualificationResult.id)
        )
        inserted_qual_id = (await session.execute(qual_stmt)).scalar_one_or_none()

        if inserted_qual_id is None:
            # Concurrent duplicate task already committed qualification
            return QualificationOutcome(
                lead_id=lead_id,
                tenant_id=tenant_id,
                status="DISPATCH_PENDING",
                skipped_duplicate=True,
                score=validated.score,
                tier=validated.tier,
            )

        outbox_stmt = (
            pg_insert(OutboxEvent)
            .values(
                tenant_id=tenant_id,
                lead_id=lead_id,
                delivery_id=crm_delivery_id,
                event_type="CRM_DELIVERY",
                target_url=target_crm_url,
                payload=crm_payload,
                correlation_id=correlation_id,
                status="DISPATCH_PENDING",
            )
            .on_conflict_do_nothing(index_elements=["delivery_id"])
            .returning(OutboxEvent.id)
        )
        crm_outbox_id = (await session.execute(outbox_stmt)).scalar_one_or_none()

        await session.execute(
            update(Lead)
            .where(Lead.id == lead_id)
            .values(status="DISPATCH_PENDING", updated_at=now)
        )
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.delivery_id == f"qualify:{tenant_id}:{lead_id}")
            .values(
                status="DISPATCHED",
                dispatched_at=now,
                attempts=attempts_used,
                locked_at=None,
                locked_by=None,
                updated_at=now,
            )
        )

    log_event(
        logger,
        logging.INFO,
        "qualification.succeeded",
        correlation_id=correlation_id,
        tenant_id=tenant_id,
        lead_id=lead_id,
        tier=validated.tier,
        score=validated.score,
    )
    return QualificationOutcome(
        lead_id=lead_id,
        tenant_id=tenant_id,
        status="DISPATCH_PENDING",
        skipped_duplicate=False,
        score=validated.score,
        tier=validated.tier,
        crm_outbox_id=crm_outbox_id,
    )
