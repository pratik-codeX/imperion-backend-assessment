import pytest
from pydantic import ValidationError

from app.core.security import (
    compute_hmac_sha256,
    compute_payload_hash,
    verify_webhook_signature,
)
from app.schemas.webhook import LeadWebhookPayload


def test_hmac_signature_raw_and_prefixed() -> None:
    body = b'{"external_lead_id":"lead-1","email":"a@example.com"}'
    secret = "unit-test-secret"
    digest = compute_hmac_sha256(body, secret)

    assert verify_webhook_signature(body, secret, digest) is True
    assert verify_webhook_signature(body, secret, f"sha256={digest}") is True
    assert verify_webhook_signature(body, secret, f"SHA256={digest.upper()}") is True


def test_hmac_signature_rejects_tampered_bytes_missing_or_wrong_secret() -> None:
    body = b'{"external_lead_id":"lead-1","email":"a@example.com"}'
    tampered = b'{"external_lead_id": "lead-1","email":"a@example.com"}'
    secret = "unit-test-secret"
    digest = compute_hmac_sha256(body, secret)

    assert verify_webhook_signature(tampered, secret, digest) is False
    assert verify_webhook_signature(body, "wrong-secret", digest) is False
    assert verify_webhook_signature(body, secret, None) is False
    assert verify_webhook_signature(body, secret, "") is False
    assert verify_webhook_signature(body, None, digest) is False


def test_payload_hash_is_deterministic_across_key_order() -> None:
    p1 = LeadWebhookPayload.model_validate(
        {
            "external_lead_id": "ext-1",
            "name": "Alice",
            "company": "Acme",
            "email": "alice@acme.example",
            "message": "Hello",
            "source_metadata": {"b": 2, "a": 1},
        }
    )
    p2 = LeadWebhookPayload.model_validate(
        {
            "email": "alice@acme.example",
            "external_lead_id": "ext-1",
            "source_metadata": {"a": 1, "b": 2},
            "message": "Hello",
            "company": "Acme",
            "name": "Alice",
        }
    )
    assert compute_payload_hash(p1.canonical_dict()) == compute_payload_hash(
        p2.canonical_dict()
    )


def test_lead_webhook_payload_validation() -> None:
    with pytest.raises(ValidationError):
        LeadWebhookPayload.model_validate(
            {"external_lead_id": "  ", "email": "alice@acme.example"}
        )
    with pytest.raises(ValidationError):
        LeadWebhookPayload.model_validate(
            {"external_lead_id": "ext-1", "email": "not-an-email"}
        )
