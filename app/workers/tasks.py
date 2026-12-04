import logging

from celery import Task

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
