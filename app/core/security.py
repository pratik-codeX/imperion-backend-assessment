import hashlib
import hmac
import json
from typing import Any


def compute_hmac_sha256(raw_body: bytes, secret: str) -> str:
    """Compute lowercase hexadecimal HMAC-SHA256 digest over raw request bytes."""
    return hmac.new(
        secret.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()


def verify_webhook_signature(
    raw_body: bytes,
    secret: str | None,
    signature_header: str | None,
) -> bool:
    """Verify X-Imperion-Signature in constant time without leaking secret or tenant existence."""
    effective_secret = secret or "imperion-dummy-hmac-key"
    expected = compute_hmac_sha256(raw_body, effective_secret)

    provided = (signature_header or "").strip()
    if provided.lower().startswith("sha256="):
        provided = provided.split("=", 1)[1].strip()
    provided_normalized = provided.lower()

    matches = hmac.compare_digest(expected, provided_normalized)
    return bool(secret) and bool(provided_normalized) and matches


def compute_payload_hash(canonical_payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hex digest over canonicalized payload fields."""
    serialized = json.dumps(
        canonical_payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(serialized).hexdigest()
