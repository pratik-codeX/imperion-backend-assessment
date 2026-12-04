import logging
import socket
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import UUID

from sqlalchemy import and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, settings
from app.core.logging import log_event
from app.database import db_transaction, tenant_transaction
from app.models import OutboxEvent, Tenant

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ClaimedOutboxTask:
    outbox_id: UUID
    tenant_id: UUID
    lead_id: UUID
    event_type: str
    delivery_id: str
    correlation_id: str
    celery_task_id: str
    attempts: int


def default_worker_id() -> str:
    return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


async def claim_pending_outbox_events(
    *,
    tenant_id: UUID,
    session_factory: async_sessionmaker[AsyncSession],
    worker_id: str,
    batch_size: int = 50,
    lock_lease_seconds: int = 90,
    sla_seconds: int = 30,
    now_utc: datetime | None = None,
) -> list[ClaimedOutboxTask]:
    """Claim due outbox events for a single tenant using FOR UPDATE SKIP LOCKED (TX1)."""
    now = now_utc or datetime.now(timezone.utc)
    lease_cutoff = now - timedelta(seconds=lock_lease_seconds)
    sla_cutoff = now - timedelta(seconds=sla_seconds)

    unlocked_or_expired = or_(
        OutboxEvent.locked_at.is_(None),
        OutboxEvent.locked_at < lease_cutoff,
    )
    due_pending = and_(
        OutboxEvent.status == "DISPATCH_PENDING",
        or_(
            OutboxEvent.next_retry_at.is_(None),
            OutboxEvent.next_retry_at <= now,
        ),
        unlocked_or_expired,
    )
    stale_enqueued = and_(
        OutboxEvent.status == "ENQUEUED",
        or_(
            OutboxEvent.published_at.is_(None),
            OutboxEvent.published_at < sla_cutoff,
        ),
        unlocked_or_expired,
    )

    claimed: list[ClaimedOutboxTask] = []
    async with tenant_transaction(tenant_id, session_factory) as session:
        rows = (
            await session.execute(
                select(OutboxEvent)
                .where(or_(due_pending, stale_enqueued))
                .order_by(OutboxEvent.created_at.asc())
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
        ).scalars().all()

        for row in rows:
            stable_task_id = f"outbox:{row.id}:attempt:{row.attempts}"
            row.locked_at = now
            row.locked_by = worker_id
            row.celery_task_id = stable_task_id
            row.updated_at = now

            claimed.append(
                ClaimedOutboxTask(
                    outbox_id=row.id,
                    tenant_id=row.tenant_id,
                    lead_id=row.lead_id,
                    event_type=row.event_type,
                    delivery_id=row.delivery_id,
                    correlation_id=row.correlation_id or "",
                    celery_task_id=stable_task_id,
                    attempts=row.attempts,
                )
            )

    return claimed


async def mark_outbox_enqueued(
    *,
    outbox_id: UUID,
    tenant_id: UUID,
    worker_id: str,
    celery_task_id: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> bool:
    """Mark a claimed outbox row ENQUEUED after broker publish using locked_by fencing (TX2)."""
    now = datetime.now(timezone.utc)
    async with tenant_transaction(tenant_id, session_factory) as session:
        res = await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.id == outbox_id,
                OutboxEvent.locked_by == worker_id,
                OutboxEvent.status.in_(("DISPATCH_PENDING", "ENQUEUED")),
            )
            .values(
                status="ENQUEUED",
                celery_task_id=celery_task_id,
                published_at=now,
                locked_at=None,
                locked_by=None,
                updated_at=now,
            )
        )
        return (res.rowcount or 0) > 0


async def release_outbox_claim_on_publish_error(
    *,
    outbox_id: UUID,
    tenant_id: UUID,
    worker_id: str,
    error_message: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Release claim and record publish error while keeping DISPATCH_PENDING for retry."""
    now = datetime.now(timezone.utc)
    async with tenant_transaction(tenant_id, session_factory) as session:
        await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.id == outbox_id,
                OutboxEvent.locked_by == worker_id,
                OutboxEvent.status.in_(("DISPATCH_PENDING", "ENQUEUED")),
            )
            .values(
                status="DISPATCH_PENDING",
                last_error=error_message[:1000],
                locked_at=None,
                locked_by=None,
                updated_at=now,
            )
        )


def publish_claimed_task(
    claimed: ClaimedOutboxTask,
    send_task_fn: Callable[..., object],
) -> None:
    """Publish a claimed outbox event to Celery with a deterministic task_id and headers."""
    headers = {"correlation_id": claimed.correlation_id}
    if claimed.event_type == "LEAD_QUALIFICATION_REQUESTED":
        send_task_fn(
            "app.workers.tasks.qualify_lead",
            args=[str(claimed.lead_id), str(claimed.tenant_id), claimed.correlation_id],
            task_id=claimed.celery_task_id,
            headers=headers,
        )
    elif claimed.event_type == "CRM_DELIVERY":
        send_task_fn(
            "app.workers.tasks.dispatch_crm_delivery",
            args=[str(claimed.outbox_id), str(claimed.tenant_id), claimed.correlation_id],
            task_id=claimed.celery_task_id,
            headers=headers,
        )
    else:
        raise ValueError(f"Unsupported outbox event_type: {claimed.event_type}")


async def relay_outbox_for_all_tenants(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    send_task_fn: Callable[..., object],
    worker_id: str | None = None,
    app_settings: Settings | None = None,
    now_utc: datetime | None = None,
) -> dict[str, int]:
    """Iterate tenants under RLS, claim pending/stale outbox events, publish, and mark ENQUEUED."""
    cfg = app_settings or settings
    relay_id = worker_id or default_worker_id()

    async with db_transaction(session_factory) as session:
        tenant_ids = list((await session.execute(select(Tenant.id))).scalars().all())

    claimed_count = 0
    enqueued_count = 0
    failed_count = 0

    for tenant_id in tenant_ids:
        claimed_batch = await claim_pending_outbox_events(
            tenant_id=tenant_id,
            session_factory=session_factory,
            worker_id=relay_id,
            batch_size=cfg.OUTBOX_RELAY_BATCH_SIZE,
            lock_lease_seconds=cfg.OUTBOX_LOCK_LEASE_SECONDS,
            sla_seconds=cfg.OUTBOX_RECONCILE_SLA_SECONDS,
            now_utc=now_utc,
        )
        claimed_count += len(claimed_batch)

        for item in claimed_batch:
            try:
                publish_claimed_task(item, send_task_fn)
                updated = await mark_outbox_enqueued(
                    outbox_id=item.outbox_id,
                    tenant_id=item.tenant_id,
                    worker_id=relay_id,
                    celery_task_id=item.celery_task_id,
                    session_factory=session_factory,
                )
                if updated:
                    enqueued_count += 1
                    log_event(
                        logger,
                        logging.INFO,
                        "outbox.relayed",
                        correlation_id=item.correlation_id,
                        tenant_id=item.tenant_id,
                        lead_id=item.lead_id,
                        outbox_id=str(item.outbox_id),
                        event_type=item.event_type,
                        task_id=item.celery_task_id,
                    )
            except Exception as exc:
                failed_count += 1
                log_event(
                    logger,
                    logging.WARNING,
                    "outbox.relay_publish_failed",
                    correlation_id=item.correlation_id,
                    tenant_id=item.tenant_id,
                    lead_id=item.lead_id,
                    outbox_id=str(item.outbox_id),
                    error_type=type(exc).__name__,
                )
                await release_outbox_claim_on_publish_error(
                    outbox_id=item.outbox_id,
                    tenant_id=item.tenant_id,
                    worker_id=relay_id,
                    error_message=f"{type(exc).__name__}: {exc}",
                    session_factory=session_factory,
                )

    return {
        "tenants_scanned": len(tenant_ids),
        "claimed": claimed_count,
        "enqueued": enqueued_count,
        "publish_errors": failed_count,
    }
