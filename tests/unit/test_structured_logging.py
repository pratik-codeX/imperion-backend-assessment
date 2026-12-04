import json
import logging
import uuid

from app.core.logging import StructuredJsonFormatter, log_context, log_event


def test_structured_json_formatter_includes_required_fields_and_redacts_secrets() -> None:
    formatter = StructuredJsonFormatter()
    test_logger = logging.getLogger("tests.structured_logging")
    corr_id = f"corr-{uuid.uuid4().hex[:8]}"
    tenant_id = uuid.uuid4()
    lead_id = uuid.uuid4()

    records: list[logging.LogRecord] = []

    class _CaptureHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    handler = _CaptureHandler()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.INFO)
    try:
        with log_context(correlation_id=corr_id, tenant_id=tenant_id, lead_id=lead_id):
            log_event(
                test_logger,
                logging.INFO,
                "webhook.lead_ingested",
                correlation_id=corr_id,
                tenant_id=tenant_id,
                lead_id=lead_id,
                webhook_secret="super-secret-must-drop",
                email="pii@example.com",
                status="INGESTED",
            )
    finally:
        test_logger.removeHandler(handler)

    assert len(records) == 1
    formatted = formatter.format(records[0])
    parsed = json.loads(formatted)

    assert set(
        {"timestamp", "level", "correlation_id", "tenant_id", "lead_id", "event"}
    ).issubset(set(parsed.keys()))
    assert parsed["level"] == "INFO"
    assert parsed["correlation_id"] == corr_id
    assert parsed["tenant_id"] == str(tenant_id)
    assert parsed["lead_id"] == str(lead_id)
    assert parsed["event"] == "webhook.lead_ingested"
    assert parsed["status"] == "INGESTED"
    assert "super-secret-must-drop" not in formatted
    assert "pii@example.com" not in formatted
