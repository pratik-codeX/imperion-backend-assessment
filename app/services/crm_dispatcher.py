import json
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import httpx
import redis.asyncio as aioredis
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, settings
from app.core.logging import log_event
from app.database import tenant_transaction
from app.models import Lead, OutboxEvent
from app.services.llm_client import compute_backoff_delay
from app.services.outbox_relay import default_worker_id

logger = logging.getLogger(__name__)

_TRANSIENT_HTTP_STATUSES = frozenset({429, 502, 503, 504})


@dataclass(frozen=True)
class CRMDispatchOutcome:
    outbox_id: UUID
    lead_id: UUID
    tenant_id: UUID
    delivery_id: str
    status: str
    attempts: int
    skipped: bool = False
    should_retry: bool = False
    retry_delay_seconds: float = 0.0
    http_status: int | None = None
    last_error: str | None = None


async def _push_crm_dlq(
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
            "crm.dlq_push_failed tenant_id=%s lead_id=%s error=%s",
            payload.get("tenant_id", ""),
            payload.get("lead_id", ""),
            type(exc).__name__,
        )
    finally:
        await client.aclose()


def _is_confirmed_409_already_delivered(
    *,
    response_text: str,
    delivery_id: str,
    prior_attempts: int,
) -> bool:
    """Confirm 409 represents idempotent prior acceptance of the same X-Delivery-ID."""
    try:
        body = json.loads(response_text)
    except (json.JSONDecodeError, TypeError):
        return False
    if not isinstance(body, dict):
        return False
    if body.get("delivery_id") == delivery_id:
        return True
    if body.get("error") == "duplicate_delivery_detected" and prior_attempts >= 1:
        return True
    return False


async def dispatch_crm_outbox_event(
    *,
    outbox_id: UUID,
    tenant_id: UUID,
    correlation_id: str = "",
    session_factory: async_sessionmaker[AsyncSession],
    http_client: httpx.AsyncClient | None = None,
    worker_id: str | None = None,
    app_settings: Settings | None = None,
    retry_base_delay: float | None = None,
) -> CRMDispatchOutcome:
    """Claim, dispatch via HTTP POST with deterministic X-Delivery-ID, and finalize outcome."""
    cfg = app_settings or settings
    claimer_id = worker_id or default_worker_id()
    now = datetime.now(timezone.utc)
    lease_cutoff = now - timedelta(seconds=cfg.OUTBOX_LOCK_LEASE_SECONDS)

    # TX1: Claim CRM_DELIVERY row with FOR UPDATE SKIP LOCKED and set locked_at/locked_by
    async with tenant_transaction(tenant_id, session_factory) as session:
        row = (
            await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.id == outbox_id,
                    OutboxEvent.event_type == "CRM_DELIVERY",
                    OutboxEvent.status.in_(("DISPATCH_PENDING", "ENQUEUED")),
                    or_(
                        OutboxEvent.locked_at.is_(None),
                        OutboxEvent.locked_at < lease_cutoff,
                    ),
                )
                .with_for_update(skip_locked=True)
            )
        ).scalar_one_or_none()

        if row is None:
            existing = (
                await session.execute(
                    select(OutboxEvent).where(OutboxEvent.id == outbox_id)
                )
            ).scalar_one_or_none()
            return CRMDispatchOutcome(
                outbox_id=outbox_id,
                lead_id=existing.lead_id if existing else outbox_id,
                tenant_id=tenant_id,
                delivery_id=existing.delivery_id if existing else "",
                status=existing.status if existing else "NOT_FOUND",
                attempts=existing.attempts if existing else 0,
                skipped=True,
            )

        row.locked_at = now
        row.locked_by = claimer_id
        row.updated_at = now

        lead_id = row.lead_id
        delivery_id = row.delivery_id
        target_url = row.target_url or cfg.MOCK_CRM_URL
        payload = dict(row.payload or {})
        effective_corr = correlation_id or row.correlation_id or ""
        prior_attempts = row.attempts
        max_attempts = row.max_attempts

    # External HTTP call strictly OUTSIDE any database transaction
    headers = {
        "Content-Type": "application/json",
        "X-Delivery-ID": delivery_id,
    }
    if effective_corr:
        headers["X-Correlation-ID"] = effective_corr

    timeout = httpx.Timeout(cfg.CRM_HTTP_TIMEOUT_SECONDS)
    http_status: int | None = None
    response_text = ""
    network_error: str | None = None

    try:
        if http_client is not None:
            resp = await http_client.post(
                target_url, json=payload, headers=headers, timeout=timeout
            )
        else:
            async with httpx.AsyncClient(timeout=timeout) as client:
                resp = await client.post(target_url, json=payload, headers=headers)
        http_status = resp.status_code
        response_text = resp.text
    except (httpx.TimeoutException, httpx.NetworkError) as exc:
        network_error = f"{type(exc).__name__}: {exc}"

    # Determine outcome
    new_attempts = prior_attempts + 1
    next_retry_at: datetime | None = None
    retry_delay = 0.0
    should_retry = False
    dispatched_at: datetime | None = None
    last_error: str | None = None

    if network_error is None and http_status is not None and 200 <= http_status < 300:
        new_status = "DISPATCHED"
        lead_status = "DISPATCHED"
        dispatched_at = datetime.now(timezone.utc)
    elif (
        network_error is None
        and http_status == 409
        and _is_confirmed_409_already_delivered(
            response_text=response_text,
            delivery_id=delivery_id,
            prior_attempts=prior_attempts,
        )
    ):
        new_status = "DISPATCHED"
        lead_status = "DISPATCHED"
        dispatched_at = datetime.now(timezone.utc)
        last_error = "Reconciled HTTP 409 duplicate_delivery_detected after prior attempt"
    elif (
        network_error is not None
        or (http_status is not None and (http_status in _TRANSIENT_HTTP_STATUSES or http_status >= 500))
    ):
        last_error = network_error or f"HTTP {http_status}: {response_text[:300]}"
        if new_attempts < max_attempts:
            new_status = "DISPATCH_PENDING"
            lead_status = "DISPATCH_PENDING"
            base = (
                cfg.CRM_RETRY_BASE_DELAY_SECONDS
                if retry_base_delay is None
                else retry_base_delay
            )
            retry_delay = compute_backoff_delay(
                max(0, new_attempts - 1),
                base_delay=base,
            )
            next_retry_at = datetime.now(timezone.utc) + timedelta(seconds=retry_delay)
            should_retry = True
        else:
            new_status = "DISPATCH_FAILED"
            lead_status = "DISPATCH_FAILED"
    else:
        new_status = "DISPATCH_FAILED"
        lead_status = "DISPATCH_FAILED"
        last_error = f"Non-retryable HTTP {http_status}: {response_text[:300]}"

    # TX2: Finalize outcome and release lock using locked_by fencing
    fin_now = datetime.now(timezone.utc)
    async with tenant_transaction(tenant_id, session_factory) as session:
        res = await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.id == outbox_id,
                OutboxEvent.locked_by == claimer_id,
                OutboxEvent.status.in_(("DISPATCH_PENDING", "ENQUEUED")),
            )
            .values(
                status=new_status,
                attempts=new_attempts,
                last_http_status=http_status,
                last_error=last_error,
                next_retry_at=next_retry_at,
                dispatched_at=dispatched_at,
                locked_at=None,
                locked_by=None,
                updated_at=fin_now,
            )
        )
        if (res.rowcount or 0) == 0:
            logger.warning(
                "crm.fencing_lost tenant_id=%s lead_id=%s outbox_id=%s worker_id=%s",
                tenant_id,
                lead_id,
                outbox_id,
                claimer_id,
            )
            return CRMDispatchOutcome(
                outbox_id=outbox_id,
                lead_id=lead_id,
                tenant_id=tenant_id,
                delivery_id=delivery_id,
                status="LOCK_LOST",
                attempts=prior_attempts,
                skipped=True,
            )

        await session.execute(
            update(Lead)
            .where(Lead.id == lead_id)
            .values(status=lead_status, updated_at=fin_now)
        )

    if new_status == "DISPATCH_FAILED":
        await _push_crm_dlq(
            redis_url=cfg.effective_celery_broker_url,
            dlq_key=cfg.CRM_DLQ_REDIS_KEY,
            payload={
                "outbox_id": str(outbox_id),
                "lead_id": str(lead_id),
                "tenant_id": str(tenant_id),
                "delivery_id": delivery_id,
                "correlation_id": effective_corr,
                "attempts": new_attempts,
                "last_http_status": http_status,
                "last_error": last_error,
                "failed_at": fin_now.isoformat(),
            },
        )
        log_event(
            logger,
            logging.ERROR,
            "crm.dispatch_failed",
            correlation_id=effective_corr,
            tenant_id=tenant_id,
            lead_id=lead_id,
            outbox_id=str(outbox_id),
            delivery_id=delivery_id,
            attempts=new_attempts,
        )
    elif new_status == "DISPATCHED":
        log_event(
            logger,
            logging.INFO,
            "crm.dispatched",
            correlation_id=effective_corr,
            tenant_id=tenant_id,
            lead_id=lead_id,
            outbox_id=str(outbox_id),
            delivery_id=delivery_id,
            attempts=new_attempts,
        )
    else:
        log_event(
            logger,
            logging.WARNING,
            "crm.retry_scheduled",
            correlation_id=effective_corr,
            tenant_id=tenant_id,
            lead_id=lead_id,
            outbox_id=str(outbox_id),
            delivery_id=delivery_id,
            attempts=new_attempts,
            delay=round(retry_delay, 2),
        )

    return CRMDispatchOutcome(
        outbox_id=outbox_id,
        lead_id=lead_id,
        tenant_id=tenant_id,
        delivery_id=delivery_id,
        status=new_status,
        attempts=new_attempts,
        skipped=False,
        should_retry=should_retry,
        retry_delay_seconds=retry_delay,
        http_status=http_status,
        last_error=last_error,
    )


async def replay_failed_crm_delivery(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> OutboxEvent | None:
    """Reset a DISPATCH_FAILED CRM outbox record to DISPATCH_PENDING preserving delivery_id."""
    now = datetime.now(timezone.utc)
    async with tenant_transaction(tenant_id, session_factory) as session:
        lead = (
            await session.execute(select(Lead).where(Lead.id == lead_id))
        ).scalar_one_or_none()
        if lead is None:
            return None

        outbox = (
            await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM_DELIVERY",
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if outbox is None:
            return None

        if outbox.status == "DISPATCH_FAILED":
            outbox.status = "DISPATCH_PENDING"
            outbox.max_attempts = max(outbox.max_attempts, outbox.attempts + 3)
            outbox.next_retry_at = now
            outbox.locked_at = None
            outbox.locked_by = None
            outbox.correlation_id = correlation_id
            outbox.updated_at = now
            lead.status = "DISPATCH_PENDING"
            lead.updated_at = now

        return outbox
