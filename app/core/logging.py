import contextvars
import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

_correlation_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "correlation_id", default=None
)
_tenant_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "tenant_id", default=None
)
_lead_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "lead_id", default=None
)

_SENSITIVE_FIELDS = frozenset(
    {
        "secret",
        "webhook_secret",
        "password",
        "authorization",
        "api_key",
        "openai_api_key",
        "x-imperion-signature",
        "signature",
        "email",
        "message",
        "raw_body",
        "payload",
    }
)


def _normalize_opt_id(val: UUID | str | None) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    return text or None


@contextmanager
def log_context(
    *,
    correlation_id: str | None = None,
    tenant_id: UUID | str | None = None,
    lead_id: UUID | str | None = None,
) -> Iterator[None]:
    """Bind correlation/tenant/lead identifiers into contextvars for nested logs."""
    tokens: list[tuple[contextvars.ContextVar[str | None], contextvars.Token[str | None]]] = []
    if correlation_id is not None:
        tokens.append((_correlation_id_var, _correlation_id_var.set(_normalize_opt_id(correlation_id))))
    if tenant_id is not None:
        tokens.append((_tenant_id_var, _tenant_id_var.set(_normalize_opt_id(tenant_id))))
    if lead_id is not None:
        tokens.append((_lead_id_var, _lead_id_var.set(_normalize_opt_id(lead_id))))
    try:
        yield
    finally:
        for var, token in reversed(tokens):
            var.reset(token)


def get_current_correlation_id() -> str | None:
    return _correlation_id_var.get()


class StructuredJsonFormatter(logging.Formatter):
    """Format log records as single-line JSON with mandatory observability fields."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat()
        correlation_id = getattr(record, "correlation_id", None) or _correlation_id_var.get()
        tenant_id = getattr(record, "tenant_id", None) or _tenant_id_var.get()
        lead_id = getattr(record, "lead_id", None) or _lead_id_var.get()
        event = getattr(record, "event", None) or record.getMessage().split(" ", 1)[0]

        payload: dict[str, Any] = {
            "timestamp": ts,
            "level": record.levelname,
            "correlation_id": _normalize_opt_id(correlation_id),
            "tenant_id": _normalize_opt_id(tenant_id),
            "lead_id": _normalize_opt_id(lead_id),
            "event": str(event),
            "logger": record.name,
        }

        extra_fields = getattr(record, "extra_fields", None)
        if isinstance(extra_fields, dict):
            for key, value in extra_fields.items():
                if key.lower() in _SENSITIVE_FIELDS:
                    continue
                payload[key] = value

        return json.dumps(payload, default=str, separators=(",", ":"))


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    *,
    correlation_id: str | None = None,
    tenant_id: UUID | str | None = None,
    lead_id: UUID | str | None = None,
    **fields: Any,
) -> None:
    """Emit a structured log event without logging secrets or sensitive PII."""
    safe_fields = {
        k: v for k, v in fields.items() if k.lower() not in _SENSITIVE_FIELDS
    }
    logger.log(
        level,
        event,
        extra={
            "event": event,
            "correlation_id": _normalize_opt_id(correlation_id),
            "tenant_id": _normalize_opt_id(tenant_id),
            "lead_id": _normalize_opt_id(lead_id),
            "extra_fields": safe_fields,
        },
    )


def configure_structured_logging(level: int | str = logging.INFO) -> None:
    """Configure JSON structured formatting on root/app loggers idempotently."""
    root = logging.getLogger()
    root.setLevel(level)

    for handler in root.handlers:
        if isinstance(handler.formatter, StructuredJsonFormatter):
            return

    if not root.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(StructuredJsonFormatter())
        root.addHandler(handler)
    else:
        for handler in root.handlers:
            handler.setFormatter(StructuredJsonFormatter())
