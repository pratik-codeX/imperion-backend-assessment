import pytest
from pydantic import ValidationError

from app.config import Settings
from app.models import Base
from app.workers.celery_app import celery_app, create_celery_app


def test_celery_settings_env_defaults_and_overrides(monkeypatch) -> None:
    monkeypatch.delenv("CELERY_BROKER_URL", raising=False)
    monkeypatch.delenv("CELERY_RESULT_BACKEND", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)

    fallback = Settings(REDIS_URL="redis://redis:6379/0", CELERY_BROKER_URL="", CELERY_RESULT_BACKEND="")
    assert fallback.effective_celery_broker_url == "redis://redis:6379/0"
    assert fallback.effective_celery_result_backend == "redis://redis:6379/0"

    custom = Settings(
        REDIS_URL="redis://redis:6379/0",
        CELERY_BROKER_URL="redis://custom-redis:6379/2",
        CELERY_RESULT_BACKEND="redis://custom-redis:6379/3",
        CELERY_TASK_SOFT_TIME_LIMIT=25,
        CELERY_TASK_TIME_LIMIT=40,
        CELERY_VISIBILITY_TIMEOUT=120,
    )
    app = create_celery_app(custom)
    assert app.conf.broker_url == "redis://custom-redis:6379/2"
    assert app.conf.result_backend == "redis://custom-redis:6379/3"
    assert app.conf.task_soft_time_limit == 25
    assert app.conf.task_time_limit == 40
    assert app.conf.broker_transport_options["visibility_timeout"] == 120


def test_celery_security_and_reliability_configuration(monkeypatch) -> None:
    for var in (
        "REDIS_URL",
        "CELERY_BROKER_URL",
        "CELERY_RESULT_BACKEND",
        "CELERY_TASK_SOFT_TIME_LIMIT",
        "CELERY_TASK_TIME_LIMIT",
        "CELERY_VISIBILITY_TIMEOUT",
        "CELERY_TASK_DEFAULT_QUEUE",
    ):
        monkeypatch.delenv(var, raising=False)

    app = create_celery_app(Settings(_env_file=None))

    assert app.conf.task_serializer == "json"
    assert app.conf.result_serializer == "json"
    assert app.conf.event_serializer == "json"
    assert app.conf.accept_content == ["json"]
    assert "pickle" not in app.conf.accept_content

    assert app.conf.task_acks_late is True
    assert app.conf.task_reject_on_worker_lost is True
    assert app.conf.worker_prefetch_multiplier == 1

    assert app.conf.task_soft_time_limit == 45
    assert app.conf.task_time_limit == 60
    assert app.conf.broker_transport_options["visibility_timeout"] == 300
    assert (
        app.conf.broker_transport_options["visibility_timeout"]
        > app.conf.task_time_limit
        > app.conf.task_soft_time_limit
    )


def test_celery_settings_reject_invalid_time_limits() -> None:
    with pytest.raises(ValidationError):
        Settings(CELERY_TASK_SOFT_TIME_LIMIT=60, CELERY_TASK_TIME_LIMIT=60)

    with pytest.raises(ValidationError):
        Settings(
            CELERY_TASK_SOFT_TIME_LIMIT=30,
            CELERY_TASK_TIME_LIMIT=60,
            CELERY_VISIBILITY_TIMEOUT=60,
        )


def test_diagnostic_ping_task_registered_and_eager_execution(monkeypatch) -> None:
    called_create_all = False

    def _fail_create_all(*args, **kwargs):
        nonlocal called_create_all
        called_create_all = True
        raise AssertionError("Base.metadata.create_all must never be called")

    monkeypatch.setattr(Base.metadata, "create_all", _fail_create_all)

    celery_app.loader.import_default_modules()
    assert "app.workers.tasks.ping" in celery_app.tasks

    eager_app = create_celery_app(Settings(_env_file=None))
    eager_app.conf.task_always_eager = True
    eager_app.conf.task_eager_propagates = True

    @eager_app.task(name="tests.unit.eager_echo", shared=False)
    def _eager_echo(value: str) -> dict[str, str]:
        return {"echo": value}

    result = _eager_echo.delay("unit-corr-1")
    assert result.get() == {"echo": "unit-corr-1"}
    assert called_create_all is False
