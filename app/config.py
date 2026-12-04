import re

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url

_VALID_PG_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    MIGRATION_DATABASE_URL: str = ""
    DATABASE_URL: str = ""
    APP_DB_USER: str = "app_user"
    APP_DB_PASSWORD: str = ""
    REDIS_URL: str = "redis://redis:6379/0"
    CELERY_BROKER_URL: str = ""
    CELERY_RESULT_BACKEND: str = ""
    CELERY_TASK_SOFT_TIME_LIMIT: int = 45
    CELERY_TASK_TIME_LIMIT: int = 60
    CELERY_VISIBILITY_TIMEOUT: int = 300
    CELERY_TASK_DEFAULT_QUEUE: str = "imperion_default"
    OUTBOX_LOCK_LEASE_SECONDS: int = 90
    OUTBOX_RECONCILE_SLA_SECONDS: int = 30
    OUTBOX_BEAT_INTERVAL_SECONDS: float = 5.0
    OUTBOX_RELAY_BATCH_SIZE: int = 50
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"
    OPENAI_API_KEY: str | None = None
    OPENAI_BASE_URL: str = "https://api.openai.com/v1"
    OPENAI_MODEL: str = "gpt-4o-mini"
    LLM_HTTP_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_SELF_CORRECTION_ATTEMPTS: int = 2
    LLM_MAX_TRANSIENT_RETRIES: int = 5
    LLM_RETRY_BASE_DELAY_SECONDS: float = 1.0
    DLQ_REDIS_KEY: str = "dlq:qualification"
    CRM_HTTP_TIMEOUT_SECONDS: float = 10.0
    CRM_RETRY_BASE_DELAY_SECONDS: float = 1.0
    CRM_DLQ_REDIS_KEY: str = "dlq:crm_delivery"
    API_HMAC_TOLERANCE_SECONDS: int = 300

    @model_validator(mode="after")
    def _validate_celery_limits(self) -> "Settings":
        if self.CELERY_TASK_SOFT_TIME_LIMIT <= 0:
            raise ValueError("CELERY_TASK_SOFT_TIME_LIMIT must be positive")
        if self.CELERY_TASK_TIME_LIMIT <= self.CELERY_TASK_SOFT_TIME_LIMIT:
            raise ValueError(
                "CELERY_TASK_TIME_LIMIT must be greater than CELERY_TASK_SOFT_TIME_LIMIT"
            )
        if self.CELERY_VISIBILITY_TIMEOUT <= self.CELERY_TASK_TIME_LIMIT:
            raise ValueError(
                "CELERY_VISIBILITY_TIMEOUT must be greater than CELERY_TASK_TIME_LIMIT"
            )
        if self.OUTBOX_LOCK_LEASE_SECONDS <= self.CELERY_TASK_TIME_LIMIT:
            raise ValueError(
                "OUTBOX_LOCK_LEASE_SECONDS must be greater than CELERY_TASK_TIME_LIMIT"
            )
        if self.OUTBOX_LOCK_LEASE_SECONDS <= self.CRM_HTTP_TIMEOUT_SECONDS:
            raise ValueError(
                "OUTBOX_LOCK_LEASE_SECONDS must be greater than CRM_HTTP_TIMEOUT_SECONDS"
            )
        return self

    @property
    def effective_celery_broker_url(self) -> str:
        """Return configured Celery broker URL, falling back to REDIS_URL."""
        return self.CELERY_BROKER_URL.strip() or self.REDIS_URL

    @property
    def effective_celery_result_backend(self) -> str:
        """Return configured Celery result backend URL, falling back to REDIS_URL."""
        return self.CELERY_RESULT_BACKEND.strip() or self.REDIS_URL

    def resolve_app_db_credentials(self) -> tuple[str, str]:
        """Resolve runtime PostgreSQL role and password from settings/DATABASE_URL without hardcoding."""
        role = self.APP_DB_USER
        password = self.APP_DB_PASSWORD

        if self.DATABASE_URL:
            parsed = make_url(self.DATABASE_URL)
            if not role and parsed.username:
                role = parsed.username
            elif parsed.username and parsed.username != role:
                role = parsed.username
            if not password and parsed.password:
                password = parsed.password

        if not role or not _VALID_PG_IDENT.match(role):
            raise ValueError("Invalid APP_DB_USER identifier")
        if not password:
            raise ValueError(
                "APP_DB_PASSWORD or DATABASE_URL password must be configured"
            )
        return role, password


settings = Settings()
