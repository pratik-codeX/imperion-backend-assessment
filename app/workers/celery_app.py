from celery import Celery
from celery.signals import after_setup_logger, after_setup_task_logger

from app.config import Settings, settings
from app.core.logging import StructuredJsonFormatter, configure_structured_logging


def create_celery_app(app_settings: Settings | None = None) -> Celery:
    """Create and configure the Celery application using Redis broker/backend.

    Importing this module does not connect to PostgreSQL, create database schemas,
    or execute Alembic migrations.
    """
    cfg = app_settings or settings

    celery = Celery(
        "imperion_worker",
        broker=cfg.effective_celery_broker_url,
        backend=cfg.effective_celery_result_backend,
        include=["app.workers.tasks"],
        set_as_current=(app_settings is None),
    )

    celery.conf.update(
        broker_url=cfg.effective_celery_broker_url,
        result_backend=cfg.effective_celery_result_backend,
        task_serializer="json",
        result_serializer="json",
        event_serializer="json",
        accept_content=["json"],
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        task_soft_time_limit=cfg.CELERY_TASK_SOFT_TIME_LIMIT,
        task_time_limit=cfg.CELERY_TASK_TIME_LIMIT,
        broker_transport_options={
            "visibility_timeout": cfg.CELERY_VISIBILITY_TIMEOUT,
        },
        broker_connection_retry_on_startup=True,
        task_default_queue=cfg.CELERY_TASK_DEFAULT_QUEUE,
        result_expires=3600,
        timezone="UTC",
        enable_utc=True,
        task_track_started=True,
        beat_schedule={
            "reconcile-outbox-periodic": {
                "task": "app.workers.tasks.reconcile_outbox",
                "schedule": cfg.OUTBOX_BEAT_INTERVAL_SECONDS,
            }
        },
    )
    return celery


celery_app = create_celery_app()


@after_setup_logger.connect
@after_setup_task_logger.connect
def _configure_celery_json_logging(logger=None, **kwargs) -> None:
    configure_structured_logging()
    if logger is not None:
        for handler in logger.handlers:
            handler.setFormatter(StructuredJsonFormatter())
