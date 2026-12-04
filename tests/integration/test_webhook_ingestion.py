import asyncio
import json
import logging
import os
import uuid

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.config import Settings
from app.core.security import compute_hmac_sha256
from app.database import (
    build_engine,
    build_sessionmaker,
    db_transaction,
    get_session_factory,
    tenant_transaction,
)
from app.main import app
from app.models import Lead, OutboxEvent, Tenant


def _get_urls() -> tuple[str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url


@pytest_asyncio.fixture
async def webhook_env():
    migration_url, runtime_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=15, max_overflow=25)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"wh-alpha-{suffix}",
        name="Webhook Alpha",
        webhook_secret=f"alpha-secret-{suffix}",
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"wh-beta-{suffix}",
        name="Webhook Beta",
        webhook_secret=f"beta-secret-{suffix}",
    )

    async with admin_factory() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    app.dependency_overrides[get_session_factory] = lambda: app_factory
    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            yield client, tenant_a, tenant_b, app_factory
    finally:
        app.dependency_overrides.clear()
        async with admin_factory() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                    {"a": tenant_a.id, "b": tenant_b.id},
                )
        await app_engine.dispose()
        await admin_engine.dispose()


def _signed_headers(raw_body: bytes, secret: str, **extra: str) -> dict[str, str]:
    sig = compute_hmac_sha256(raw_body, secret)
    headers = {
        "Content-Type": "application/json",
        "X-Imperion-Signature": f"sha256={sig}",
    }
    headers.update(extra)
    return headers


@pytest.mark.asyncio
async def test_webhook_hmac_auth_failures_and_unknown_tenant(webhook_env, caplog) -> None:
    client, tenant_a, _, _ = webhook_env
    body = json.dumps(
        {
            "external_lead_id": "auth-test-1",
            "name": "Secret User",
            "company": "Acme",
            "email": "secret-lead@acme.example",
            "message": "Sensitive inquiry",
        }
    ).encode("utf-8")

    with caplog.at_level(logging.INFO):
        # Missing signature
        resp_missing = await client.post(
            f"/v1/webhooks/{tenant_a.slug}/leads",
            content=body,
            headers={"Content-Type": "application/json"},
        )
        # Invalid signature
        resp_invalid = await client.post(
            f"/v1/webhooks/{tenant_a.slug}/leads",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": "sha256=" + ("0" * 64),
            },
        )
        # Unknown tenant with arbitrary signature must not leak existence
        resp_unknown = await client.post(
            "/v1/webhooks/nonexistent-tenant-slug/leads",
            content=body,
            headers=_signed_headers(body, tenant_a.webhook_secret),
        )

    assert resp_missing.status_code == 401
    assert resp_invalid.status_code == 401
    assert resp_unknown.status_code == 401
    assert resp_missing.json() == resp_invalid.json() == resp_unknown.json()

    # Secrets and sensitive lead fields must never appear in logs
    log_text = caplog.text
    assert tenant_a.webhook_secret not in log_text
    assert "secret-lead@acme.example" not in log_text
    assert "Sensitive inquiry" not in log_text


@pytest.mark.asyncio
async def test_valid_lead_creation_duplicate_and_conflict(webhook_env, caplog) -> None:
    client, tenant_a, _, app_factory = webhook_env
    payload_dict = {
        "external_lead_id": "lead-dup-1",
        "name": "Jane Doe",
        "company": "Imperion Test",
        "email": "jane@imperion-test.example",
        "message": "Requesting enterprise demo",
        "source_metadata": {"utm_source": "docs"},
    }
    raw_body = json.dumps(payload_dict).encode("utf-8")
    corr_id = f"corr-{uuid.uuid4().hex[:8]}"

    with caplog.at_level(logging.INFO):
        r1 = await client.post(
            f"/v1/webhooks/{tenant_a.slug}/leads",
            content=raw_body,
            headers=_signed_headers(
                raw_body,
                tenant_a.webhook_secret,
                **{
                    "X-Idempotency-Key": "idem-key-1",
                    "X-Correlation-ID": corr_id,
                },
            ),
        )
    assert r1.status_code == 202
    data1 = r1.json()
    assert data1["duplicate"] is False
    assert data1["enqueue_intent_created"] is True
    assert data1["status"] == "INGESTED"
    assert data1["correlation_id"] == corr_id

    # Identical duplicate request
    r2 = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=raw_body,
        headers=_signed_headers(
            raw_body,
            tenant_a.webhook_secret,
            **{"X-Idempotency-Key": "idem-key-1"},
        ),
    )
    assert r2.status_code == 200
    data2 = r2.json()
    assert data2["lead_id"] == data1["lead_id"]
    assert data2["duplicate"] is True
    assert data2["enqueue_intent_created"] is False

    # Same external_lead_id with changed payload -> 409 Conflict
    changed_payload = dict(payload_dict, message="Changed message body")
    changed_raw = json.dumps(changed_payload).encode("utf-8")
    r_conflict_ext = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=changed_raw,
        headers=_signed_headers(
            changed_raw,
            tenant_a.webhook_secret,
            **{"X-Idempotency-Key": "idem-key-1"},
        ),
    )
    assert r_conflict_ext.status_code == 409

    # Same X-Idempotency-Key with different external_lead_id -> 409 Conflict
    other_ext_payload = dict(payload_dict, external_lead_id="lead-other-ext")
    other_ext_raw = json.dumps(other_ext_payload).encode("utf-8")
    r_conflict_idem = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=other_ext_raw,
        headers=_signed_headers(
            other_ext_raw,
            tenant_a.webhook_secret,
            **{"X-Idempotency-Key": "idem-key-1"},
        ),
    )
    assert r_conflict_idem.status_code == 409

    # Same external_lead_id, different non-null X-Idempotency-Key, identical payload -> 200 duplicate
    r_diff_key_same_payload = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=raw_body,
        headers=_signed_headers(
            raw_body,
            tenant_a.webhook_secret,
            **{"X-Idempotency-Key": "idem-key-2"},
        ),
    )
    assert r_diff_key_same_payload.status_code == 200
    data_diff_key = r_diff_key_same_payload.json()
    assert data_diff_key["lead_id"] == data1["lead_id"]
    assert data_diff_key["duplicate"] is True
    assert data_diff_key["enqueue_intent_created"] is False

    # Same external_lead_id, different non-null X-Idempotency-Key, changed payload -> 409 Conflict
    changed_diff_key_payload = dict(payload_dict, message="Changed with new key")
    changed_diff_key_raw = json.dumps(changed_diff_key_payload).encode("utf-8")
    r_diff_key_changed_payload = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=changed_diff_key_raw,
        headers=_signed_headers(
            changed_diff_key_raw,
            tenant_a.webhook_secret,
            **{"X-Idempotency-Key": "idem-key-3"},
        ),
    )
    assert r_diff_key_changed_payload.status_code == 409

    # Same external_lead_id with changed payload (even without X-Idempotency-Key) -> 409 Conflict
    changed_no_idem = dict(payload_dict, email="other@imperion-test.example")
    changed_no_idem_raw = json.dumps(changed_no_idem).encode("utf-8")
    r_conflict_no_idem = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=changed_no_idem_raw,
        headers=_signed_headers(changed_no_idem_raw, tenant_a.webhook_secret),
    )
    assert r_conflict_no_idem.status_code == 409

    # Valid HMAC with malformed JSON / invalid fields -> 422 without echoing sensitive input
    bad_json = b'{"external_lead_id":"bad-1","email":"not-valid"}'
    r_bad_payload = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=bad_json,
        headers=_signed_headers(bad_json, tenant_a.webhook_secret),
    )
    assert r_bad_payload.status_code == 422
    assert "not-valid" not in r_bad_payload.text

    # Verify DB state: exactly 1 Lead and 1 OutboxEvent enqueue intent
    async with tenant_transaction(tenant_a.id, app_factory) as session:
        leads = (await session.execute(select(Lead))).scalars().all()
        intents = (await session.execute(select(OutboxEvent))).scalars().all()
        assert len(leads) == 1
        assert str(leads[0].id) == data1["lead_id"]
        assert len(intents) == 1
        assert intents[0].lead_id == leads[0].id
        assert intents[0].delivery_id == f"qualify:{tenant_a.id}:{leads[0].id}"
        assert intents[0].status == "DISPATCH_PENDING"

    # Secrets and sensitive lead fields must not be logged on success either
    log_text = caplog.text
    assert tenant_a.webhook_secret not in log_text
    assert "jane@imperion-test.example" not in log_text
    assert "Requesting enterprise demo" not in log_text


@pytest.mark.asyncio
async def test_30_concurrent_identical_webhooks_create_one_lead_and_one_intent(
    webhook_env,
) -> None:
    client, tenant_a, _, app_factory = webhook_env
    raw_body = json.dumps(
        {
            "external_lead_id": "burst-lead-1",
            "name": "Burst User",
            "company": "Burst Inc",
            "email": "burst@burst.example",
            "message": "Concurrent burst test",
        }
    ).encode("utf-8")
    headers = _signed_headers(
        raw_body,
        tenant_a.webhook_secret,
        **{"X-Idempotency-Key": "burst-idem-1"},
    )

    responses = await asyncio.gather(
        *[
            client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=raw_body,
                headers=headers,
            )
            for _ in range(30)
        ]
    )

    status_codes = [r.status_code for r in responses]
    assert status_codes.count(202) == 1
    assert status_codes.count(200) == 29

    payloads = [r.json() for r in responses]
    lead_ids = {p["lead_id"] for p in payloads}
    assert len(lead_ids) == 1
    assert sum(1 for p in payloads if p["enqueue_intent_created"]) == 1
    assert sum(1 for p in payloads if not p["duplicate"]) == 1

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        leads = (await session.execute(select(Lead))).scalars().all()
        intents = (await session.execute(select(OutboxEvent))).scalars().all()
        assert len(leads) == 1
        assert len(intents) == 1


@pytest.mark.asyncio
async def test_50_concurrent_identical_webhooks_create_one_lead_and_one_intent(
    webhook_env,
) -> None:
    client, tenant_a, _, app_factory = webhook_env
    raw_body = json.dumps(
        {
            "external_lead_id": "burst-lead-50",
            "name": "Burst Fifty",
            "company": "Burst Inc",
            "email": "burst50@burst.example",
            "message": "50x concurrent burst test",
        }
    ).encode("utf-8")
    headers = _signed_headers(
        raw_body,
        tenant_a.webhook_secret,
        **{"X-Idempotency-Key": "burst-idem-50"},
    )

    responses = await asyncio.gather(
        *[
            client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=raw_body,
                headers=headers,
            )
            for _ in range(50)
        ]
    )

    status_codes = [r.status_code for r in responses]
    assert 500 not in status_codes
    assert all(code in (200, 202) for code in status_codes)
    assert status_codes.count(202) == 1
    assert status_codes.count(200) == 49

    payloads = [r.json() for r in responses]
    lead_ids = {p["lead_id"] for p in payloads}
    assert len(lead_ids) == 1
    assert sum(1 for p in payloads if p["enqueue_intent_created"]) == 1
    assert sum(1 for p in payloads if not p["duplicate"]) == 1

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        leads = (await session.execute(select(Lead))).scalars().all()
        intents = (await session.execute(select(OutboxEvent))).scalars().all()
        assert len(leads) == 1
        assert len(intents) == 1


@pytest.mark.asyncio
async def test_cross_tenant_isolation_and_missing_context_protection(
    webhook_env,
) -> None:
    client, tenant_a, tenant_b, app_factory = webhook_env
    shared_ext_id = "shared-ext-100"

    body_a = json.dumps(
        {
            "external_lead_id": shared_ext_id,
            "name": "Tenant A Lead",
            "company": "Alpha",
            "email": "a@alpha.example",
            "message": "Alpha message",
        }
    ).encode("utf-8")
    body_b = json.dumps(
        {
            "external_lead_id": shared_ext_id,
            "name": "Tenant B Lead",
            "company": "Beta",
            "email": "b@beta.example",
            "message": "Beta message",
        }
    ).encode("utf-8")

    # Tenant A signature cannot authenticate against Tenant B's endpoint
    r_cross_sig = await client.post(
        f"/v1/webhooks/{tenant_b.slug}/leads",
        content=body_b,
        headers=_signed_headers(body_b, tenant_a.webhook_secret),
    )
    assert r_cross_sig.status_code == 401

    ra = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=body_a,
        headers=_signed_headers(body_a, tenant_a.webhook_secret),
    )
    rb = await client.post(
        f"/v1/webhooks/{tenant_b.slug}/leads",
        content=body_b,
        headers=_signed_headers(body_b, tenant_b.webhook_secret),
    )
    assert ra.status_code == 202
    assert rb.status_code == 202
    lead_a_id = uuid.UUID(ra.json()["lead_id"])
    lead_b_id = uuid.UUID(rb.json()["lead_id"])
    assert lead_a_id != lead_b_id

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        a_leads = (await session.execute(select(Lead))).scalars().all()
        a_intents = (await session.execute(select(OutboxEvent))).scalars().all()
        assert [l.id for l in a_leads] == [lead_a_id]
        assert [i.lead_id for i in a_intents] == [lead_a_id]

    async with tenant_transaction(tenant_b.id, app_factory) as session:
        b_leads = (await session.execute(select(Lead))).scalars().all()
        b_intents = (await session.execute(select(OutboxEvent))).scalars().all()
        assert [l.id for l in b_leads] == [lead_b_id]
        assert [i.lead_id for i in b_intents] == [lead_b_id]

    # Missing tenant context cannot read either tenant's leads or enqueue intents
    async with db_transaction(app_factory) as session:
        assert (await session.execute(select(Lead))).scalars().all() == []
        assert (await session.execute(select(OutboxEvent))).scalars().all() == []


@pytest.mark.asyncio
async def test_oversized_headers_return_422_after_auth_and_preserve_401_on_bad_auth(
    webhook_env,
) -> None:
    client, tenant_a, _, app_factory = webhook_env
    raw_body = json.dumps(
        {
            "external_lead_id": "hdr-len-1",
            "name": "Header Check",
            "company": "Acme",
            "email": "hdr@acme.example",
            "message": "Testing header bounds",
        }
    ).encode("utf-8")

    too_long_idem = "k" * 256
    too_long_corr = "c" * 129

    # Authentication must run before header-length validation (no tenant existence leak)
    r_bad_sig = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Imperion-Signature": "sha256=" + ("0" * 64),
            "X-Idempotency-Key": too_long_idem,
            "X-Correlation-ID": too_long_corr,
        },
    )
    r_unknown_tenant = await client.post(
        "/v1/webhooks/nonexistent-slug/leads",
        content=raw_body,
        headers=_signed_headers(
            raw_body,
            tenant_a.webhook_secret,
            **{
                "X-Idempotency-Key": too_long_idem,
                "X-Correlation-ID": too_long_corr,
            },
        ),
    )
    assert r_bad_sig.status_code == 401
    assert r_unknown_tenant.status_code == 401
    assert r_bad_sig.json() == r_unknown_tenant.json()

    # Valid HMAC + oversized X-Idempotency-Key (>255) -> 422 without echoing value
    r_long_idem = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=raw_body,
        headers=_signed_headers(
            raw_body,
            tenant_a.webhook_secret,
            **{"X-Idempotency-Key": too_long_idem},
        ),
    )
    assert r_long_idem.status_code == 422
    assert too_long_idem not in r_long_idem.text

    # Valid HMAC + oversized X-Correlation-ID (>128) -> 422 without echoing value
    r_long_corr = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=raw_body,
        headers=_signed_headers(
            raw_body,
            tenant_a.webhook_secret,
            **{"X-Correlation-ID": too_long_corr},
        ),
    )
    assert r_long_corr.status_code == 422
    assert too_long_corr not in r_long_corr.text

    # Exact boundary lengths (255 and 128) -> 202 Accepted
    r_boundary = await client.post(
        f"/v1/webhooks/{tenant_a.slug}/leads",
        content=raw_body,
        headers=_signed_headers(
            raw_body,
            tenant_a.webhook_secret,
            **{
                "X-Idempotency-Key": "k" * 255,
                "X-Correlation-ID": "c" * 128,
            },
        ),
    )
    assert r_boundary.status_code == 202

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        leads = (await session.execute(select(Lead))).scalars().all()
        assert len(leads) == 1


@pytest.mark.asyncio
async def test_concurrent_unique_constraint_collisions(webhook_env) -> None:
    client, tenant_a, _, app_factory = webhook_env

    # Scenario A: (ext-1, idem-1) racing (ext-1, idem-2) with identical payload
    body_ext1 = json.dumps(
        {
            "external_lead_id": "race-ext-1",
            "name": "Race User",
            "company": "Race Co",
            "email": "race@race.example",
            "message": "Collision A",
        }
    ).encode("utf-8")

    tasks_a = []
    for i in range(10):
        tasks_a.append(
            client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=body_ext1,
                headers=_signed_headers(
                    body_ext1,
                    tenant_a.webhook_secret,
                    **{"X-Idempotency-Key": "race-idem-1"},
                ),
            )
        )
        tasks_a.append(
            client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=body_ext1,
                headers=_signed_headers(
                    body_ext1,
                    tenant_a.webhook_secret,
                    **{"X-Idempotency-Key": f"race-idem-2-{i}"},
                ),
            )
        )

    responses_a = await asyncio.gather(*tasks_a)
    codes_a = [r.status_code for r in responses_a]
    assert all(c in (200, 202) for c in codes_a), f"Unexpected status codes: {codes_a}"
    assert codes_a.count(202) == 1
    assert codes_a.count(200) == 19
    assert len({r.json()["lead_id"] for r in responses_a}) == 1
    assert sum(1 for r in responses_a if r.json()["enqueue_intent_created"]) == 1

    # Scenario B: (ext-1, idem-1) racing (ext-2, idem-1) sharing the same X-Idempotency-Key
    body_b1 = json.dumps(
        {
            "external_lead_id": "race2-ext-1",
            "name": "Race B1",
            "company": "Race Co",
            "email": "b1@race.example",
            "message": "Collision B1",
        }
    ).encode("utf-8")
    body_b2 = json.dumps(
        {
            "external_lead_id": "race2-ext-2",
            "name": "Race B2",
            "company": "Race Co",
            "email": "b2@race.example",
            "message": "Collision B2",
        }
    ).encode("utf-8")

    tasks_b = []
    for _ in range(5):
        tasks_b.append(
            client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=body_b1,
                headers=_signed_headers(
                    body_b1,
                    tenant_a.webhook_secret,
                    **{"X-Idempotency-Key": "race2-shared-idem"},
                ),
            )
        )
        tasks_b.append(
            client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=body_b2,
                headers=_signed_headers(
                    body_b2,
                    tenant_a.webhook_secret,
                    **{"X-Idempotency-Key": "race2-shared-idem"},
                ),
            )
        )

    responses_b = await asyncio.gather(*tasks_b)
    codes_b = [r.status_code for r in responses_b]
    assert all(c in (200, 202, 409) for c in codes_b), f"Unexpected status codes: {codes_b}"
    assert codes_b.count(202) == 1
    assert codes_b.count(409) == 5
    assert codes_b.count(200) == 4
    success_lead_ids = {
        r.json()["lead_id"] for r in responses_b if r.status_code in (200, 202)
    }
    assert len(success_lead_ids) == 1

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        leads = (await session.execute(select(Lead))).scalars().all()
        intents = (await session.execute(select(OutboxEvent))).scalars().all()
        # 1 from Scenario A + 1 from Scenario B
        assert len(leads) == 2
        assert len(intents) == 2
