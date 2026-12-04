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


def build_canonical_api_message(
    *,
    method: str,
    path: str,
    query: str,
    timestamp: str,
    raw_body: bytes,
) -> bytes:
    """Build canonical UTF-8 signing message for tenant-scoped API authentication."""
    body_sha256 = hashlib.sha256(raw_body).hexdigest()
    canonical = f"{method.upper()}\n{path}\n{query}\n{timestamp}\n{body_sha256}"
    return canonical.encode("utf-8")


def verify_api_request_signature(
    *,
    method: str,
    path: str,
    query: str,
    timestamp_header: str | None,
    raw_body: bytes,
    secret: str | None,
    signature_header: str | None,
    now_epoch: int,
    tolerance_seconds: int = 300,
) -> bool:
    """Verify tenant-scoped API HMAC signature with replay-window and constant-time checks."""
    ts_str = (timestamp_header or "").strip()
    valid_timestamp = False
    try:
        ts_val = int(ts_str)
        if abs(now_epoch - ts_val) <= tolerance_seconds:
            valid_timestamp = True
    except ValueError:
        valid_timestamp = False

    canonical_bytes = build_canonical_api_message(
        method=method,
        path=path,
        query=query,
        timestamp=ts_str,
        raw_body=raw_body,
    )
    sig_ok = verify_webhook_signature(canonical_bytes, secret, signature_header)
    return valid_timestamp and sig_ok
