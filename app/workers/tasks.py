import asyncio
import logging
from uuid import UUID

from celery import Task

from app.config import settings
from app.database import worker_session_factory
from app.schemas.qualification import TransientLLMError
from app.services.crm_dispatcher import dispatch_crm_outbox_event
from app.services.llm_client import compute_backoff_delay
from app.services.outbox_relay import relay_outbox_for_all_tenants
from app.services.qualification import qualify_lead_for_tenant
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(
    name="app.workers.tasks.ping",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def ping(self: Task, correlation_id: str | None = None) -> dict[str, str]:
    """Diagnostic task verifying Celery worker task receipt, execution, and JSON serialization."""
    corr = (correlation_id or "").strip()
    task_id = str(getattr(self.request, "id", "") or "")
    logger.info(
        "celery.diagnostic_ping task_id=%s correlation_id=%s",
        task_id,
        corr,
    )
    return {
        "status": "pong",
        "task_id": task_id,
        "correlation_id": corr,
    }


def _resolve_correlation_id(task: Task, explicit_correlation_id: str | None) -> str:
    if explicit_correlation_id and explicit_correlation_id.strip():
        return explicit_correlation_id.strip()
    headers = getattr(task.request, "headers", None) or {}
    header_corr = headers.get("correlation_id") or headers.get("X-Correlation-ID") or ""
    return str(header_corr).strip()


@celery_app.task(
    name="app.workers.tasks.qualify_lead",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=10,
)
def qualify_lead(
    self: Task,
    lead_id: str,
    tenant_id: str,
    correlation_id: str | None = None,
) -> dict[str, str | int | bool | None]:
    """Asynchronously qualify a tenant lead under PostgreSQL RLS using primitive task args."""
    corr = _resolve_correlation_id(self, correlation_id)
    parsed_lead_id = UUID(str(lead_id))
    parsed_tenant_id = UUID(str(tenant_id))
    current_retries = int(getattr(self.request, "retries", 0) or 0)

    async def _run():
        async with worker_session_factory() as session_factory:
            return await qualify_lead_for_tenant(
                lead_id=parsed_lead_id,
                tenant_id=parsed_tenant_id,
                correlation_id=corr,
                session_factory=session_factory,
                current_retry_count=current_retries,
                max_transient_retries=settings.LLM_MAX_TRANSIENT_RETRIES,
            )

    try:
        outcome = asyncio.run(_run())
    except TransientLLMError as exc:
        if current_retries < settings.LLM_MAX_TRANSIENT_RETRIES:
            countdown = compute_backoff_delay(
                current_retries,
                base_delay=settings.LLM_RETRY_BASE_DELAY_SECONDS,
            )
            logger.warning(
                "qualification.transient_retry tenant_id=%s lead_id=%s correlation_id=%s retry=%d countdown=%.2f",
                parsed_tenant_id,
                parsed_lead_id,
                corr,
                current_retries + 1,
                countdown,
            )
            raise self.retry(exc=exc, countdown=countdown)
        raise

    return {
        "lead_id": str(outcome.lead_id),
        "tenant_id": str(outcome.tenant_id),
        "status": outcome.status,
        "skipped_duplicate": outcome.skipped_duplicate,
        "score": outcome.score,
        "tier": outcome.tier,
        "crm_outbox_id": str(outcome.crm_outbox_id) if outcome.crm_outbox_id else None,
    }


@celery_app.task(
    name="app.workers.tasks.reconcile_outbox",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def reconcile_outbox(self: Task) -> dict[str, int]:
    """Periodic Celery Beat task claiming pending/stale outbox events and publishing them."""
    worker_id = f"beat-relay-{getattr(self.request, 'id', '') or 'manual'}"

    async def _run() -> dict[str, int]:
        async with worker_session_factory() as session_factory:
            return await relay_outbox_for_all_tenants(
                session_factory=session_factory,
                send_task_fn=celery_app.send_task,
                worker_id=worker_id,
                app_settings=settings,
            )

    return asyncio.run(_run())


@celery_app.task(
    name="app.workers.tasks.dispatch_crm_delivery",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=10,
)
def dispatch_crm_delivery(
    self: Task,
    outbox_id: str,
    tenant_id: str,
    correlation_id: str | None = None,
) -> dict[str, str | int | bool | None]:
    """Dispatch a claimed CRM_DELIVERY outbox event using deterministic X-Delivery-ID."""
    corr = _resolve_correlation_id(self, correlation_id)
    parsed_outbox_id = UUID(str(outbox_id))
    parsed_tenant_id = UUID(str(tenant_id))
    task_worker_id = f"celery-{getattr(self.request, 'id', '') or 'task'}"

    async def _run():
        async with worker_session_factory() as session_factory:
            return await dispatch_crm_outbox_event(
                outbox_id=parsed_outbox_id,
                tenant_id=parsed_tenant_id,
                correlation_id=corr,
                session_factory=session_factory,
                worker_id=task_worker_id,
                app_settings=settings,
            )

    outcome = asyncio.run(_run())
    if outcome.should_retry:
        raise self.retry(countdown=outcome.retry_delay_seconds)

    return {
        "outbox_id": str(outcome.outbox_id),
        "lead_id": str(outcome.lead_id),
        "tenant_id": str(outcome.tenant_id),
        "delivery_id": outcome.delivery_id,
        "status": outcome.status,
        "attempts": outcome.attempts,
        "skipped": outcome.skipped,
        "http_status": outcome.http_status,
    }
