import os
import time
import uuid

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.config import Settings
from app.core.security import build_canonical_api_message, compute_hmac_sha256
from app.database import (
    build_engine,
    build_sessionmaker,
    db_transaction,
    get_session_factory,
    tenant_transaction,
)
from app.main import app
from app.models import Lead, OutboxEvent, QualificationResult, Tenant


def _get_urls() -> tuple[str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url


def _api_auth_headers(
    *,
    tenant: Tenant,
    method: str,
    path: str,
    query: str = "",
    raw_body: bytes = b"",
    timestamp: int | None = None,
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    ts = str(int(time.time()) if timestamp is None else timestamp)
    canonical = build_canonical_api_message(
        method=method,
        path=path,
        query=query,
        timestamp=ts,
        raw_body=raw_body,
    )
    sig = compute_hmac_sha256(canonical, tenant.webhook_secret)
    headers = {
        "X-Imperion-Tenant": tenant.slug,
        "X-Imperion-Timestamp": ts,
        "X-Imperion-Signature": f"sha256={sig}",
    }
    if extra:
        headers.update(extra)
    return headers


@pytest_asyncio.fixture
async def api_env():
    migration_url, runtime_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=8, max_overflow=8)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"api-a-{suffix}",
        name="API Alpha",
        webhook_secret=f"api-secret-a-{suffix}",
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"api-b-{suffix}",
        name="API Beta",
        webhook_secret=f"api-secret-b-{suffix}",
    )

    async with admin_factory() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    # Seed Tenant A leads (one DISPATCHED HOT, one DISPATCH_FAILED WARM) & Tenant B lead (DISPATCH_FAILED HOT)
    lead_a1 = uuid.uuid4()
    lead_a2 = uuid.uuid4()
    lead_b1 = uuid.uuid4()

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        session.add_all(
            [
                Lead(
                    id=lead_a1,
                    tenant_id=tenant_a.id,
                    external_lead_id=f"ext-a1-{suffix}",
                    name="Alice One",
                    company="Alpha",
                    email="a1@alpha.example",
                    message="Ready",
                    status="DISPATCHED",
                ),
                Lead(
                    id=lead_a2,
                    tenant_id=tenant_a.id,
                    external_lead_id=f"ext-a2-{suffix}",
                    name="Alice Two",
                    company="Alpha",
                    email="a2@alpha.example",
                    message="Later",
                    status="DISPATCH_FAILED",
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                QualificationResult(
                    tenant_id=tenant_a.id,
                    lead_id=lead_a1,
                    score=92,
                    tier="HOT",
                    intent_category="demo",
                    reasoning="Immediate purchase intent",
                ),
                QualificationResult(
                    tenant_id=tenant_a.id,
                    lead_id=lead_a2,
                    score=55,
                    tier="WARM",
                    intent_category="pricing",
                    reasoning="Evaluating options",
                ),
                OutboxEvent(
                    tenant_id=tenant_a.id,
                    lead_id=lead_a1,
                    delivery_id=f"dlv_{tenant_a.id}_{lead_a1}",
                    event_type="CRM_DELIVERY",
                    target_url="http://mock_services:8001/mock-crm/leads",
                    payload={"lead_id": str(lead_a1)},
                    status="DISPATCHED",
                    attempts=3,
                ),
                OutboxEvent(
                    tenant_id=tenant_a.id,
                    lead_id=lead_a2,
                    delivery_id=f"dlv_{tenant_a.id}_{lead_a2}",
                    event_type="CRM_DELIVERY",
                    target_url="http://mock_services:8001/mock-crm/leads",
                    payload={"lead_id": str(lead_a2)},
                    status="DISPATCH_FAILED",
                    attempts=5,
                    last_http_status=503,
                    last_error="HTTP 503",
                ),
            ]
        )

    async with tenant_transaction(tenant_b.id, app_factory) as session:
        session.add(
            Lead(
                id=lead_b1,
                tenant_id=tenant_b.id,
                external_lead_id=f"ext-b1-{suffix}",
                name="Bob One",
                company="Beta",
                email="b1@beta.example",
                message="Secret Beta",
                status="DISPATCH_FAILED",
            )
        )
        await session.flush()
        session.add_all(
            [
                QualificationResult(
                    tenant_id=tenant_b.id,
                    lead_id=lead_b1,
                    score=80,
                    tier="HOT",
                    intent_category="demo",
                    reasoning="Beta lead",
                ),
                OutboxEvent(
                    tenant_id=tenant_b.id,
                    lead_id=lead_b1,
                    delivery_id=f"dlv_{tenant_b.id}_{lead_b1}",
                    event_type="CRM_DELIVERY",
                    target_url="http://mock_services:8001/mock-crm/leads",
                    payload={"lead_id": str(lead_b1)},
                    status="DISPATCH_FAILED",
                    attempts=5,
                    last_http_status=503,
                ),
            ]
        )

    app.dependency_overrides[get_session_factory] = lambda: app_factory
    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client, tenant_a, tenant_b, lead_a1, lead_a2, lead_b1, app_factory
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


@pytest.mark.asyncio
async def test_tenant_api_authentication_rejects_unsigned_expired_or_spoofed(api_env) -> None:
    client, tenant_a, tenant_b, _, _, lead_b1, _ = api_env

    # Unsigned X-Imperion-Tenant header alone must fail with 401
    r_unsigned = await client.get(
        "/v1/leads",
        headers={"X-Imperion-Tenant": tenant_a.slug},
    )
    # Expired timestamp (> 300s) -> 401
    r_expired = await client.get(
        "/v1/leads",
        headers=_api_auth_headers(
            tenant=tenant_a,
            method="GET",
            path="/v1/leads",
            timestamp=int(time.time()) - 600,
        ),
    )
    # Tenant B signature claiming Tenant A slug -> 401
    bad_headers = _api_auth_headers(tenant=tenant_b, method="GET", path="/v1/leads")
    bad_headers["X-Imperion-Tenant"] = tenant_a.slug
    r_wrong_secret = await client.get("/v1/leads", headers=bad_headers)

    # Unknown tenant -> uniform 401
    unknown_headers = _api_auth_headers(tenant=tenant_a, method="GET", path="/v1/leads")
    unknown_headers["X-Imperion-Tenant"] = "no-such-tenant"
    r_unknown = await client.get("/v1/leads", headers=unknown_headers)

    assert r_unsigned.status_code == 401
    assert r_expired.status_code == 401
    assert r_wrong_secret.status_code == 401
    assert r_unknown.status_code == 401
    assert r_unsigned.json() == r_expired.json() == r_wrong_secret.json() == r_unknown.json()

    # Cross-tenant replay without valid Tenant B auth cannot bypass via body/path
    r_unauth_replay = await client.post(f"/v1/leads/{lead_b1}/replay")
    assert r_unauth_replay.status_code == 401


@pytest.mark.asyncio
async def test_tenant_scoped_list_fetch_and_cross_tenant_404(api_env) -> None:
    client, tenant_a, tenant_b, lead_a1, lead_a2, lead_b1, app_factory = api_env

    # List all leads for Tenant A (never sees Tenant B's lead_b1)
    r_list = await client.get(
        "/v1/leads",
        headers=_api_auth_headers(tenant=tenant_a, method="GET", path="/v1/leads"),
    )
    assert r_list.status_code == 200
    body = r_list.json()
    assert body["total"] == 2
    returned_ids = {item["id"] for item in body["items"]}
    assert returned_ids == {str(lead_a1), str(lead_a2)}
    assert str(lead_b1) not in returned_ids

    # Filter by status=DISPATCH_FAILED & tier=WARM
    query_str = "status=DISPATCH_FAILED&tier=WARM&limit=1&offset=0"
    r_filtered = await client.get(
        f"/v1/leads?{query_str}",
        headers=_api_auth_headers(
            tenant=tenant_a, method="GET", path="/v1/leads", query=query_str
        ),
    )
    assert r_filtered.status_code == 200
    f_body = r_filtered.json()
    assert f_body["total"] == 1
    assert len(f_body["items"]) == 1
    assert f_body["items"][0]["id"] == str(lead_a2)
    assert f_body["items"][0]["qualification"]["tier"] == "WARM"
    assert f_body["items"][0]["delivery"]["status"] == "DISPATCH_FAILED"

    # Fetch own lead -> 200 OK
    r_own = await client.get(
        f"/v1/leads/{lead_a1}",
        headers=_api_auth_headers(
            tenant=tenant_a, method="GET", path=f"/v1/leads/{lead_a1}"
        ),
    )
    assert r_own.status_code == 200
    assert r_own.json()["qualification"]["score"] == 92
    assert r_own.json()["delivery"]["status"] == "DISPATCHED"

    # Cross-tenant fetch (Tenant A requesting Tenant B's lead_b1) -> 404 Not Found
    r_cross = await client.get(
        f"/v1/leads/{lead_b1}",
        headers=_api_auth_headers(
            tenant=tenant_a, method="GET", path=f"/v1/leads/{lead_b1}"
        ),
    )
    assert r_cross.status_code == 404

    # Missing DB tenant context returns zero rows
    async with db_transaction(app_factory) as session:
        assert (await session.execute(select(Lead))).scalars().all() == []


@pytest.mark.asyncio
async def test_tenant_scoped_replay_and_cross_tenant_replay_404(api_env) -> None:
    client, tenant_a, tenant_b, lead_a1, lead_a2, lead_b1, app_factory = api_env

    # Cross-tenant replay -> 404 Not Found (does not disclose Tenant B record)
    r_cross_replay = await client.post(
        f"/v1/leads/{lead_b1}/replay",
        headers=_api_auth_headers(
            tenant=tenant_a, method="POST", path=f"/v1/leads/{lead_b1}/replay"
        ),
    )
    assert r_cross_replay.status_code == 404

    # Replay already DISPATCHED lead -> 409 Conflict
    r_already_ok = await client.post(
        f"/v1/leads/{lead_a1}/replay",
        headers=_api_auth_headers(
            tenant=tenant_a, method="POST", path=f"/v1/leads/{lead_a1}/replay"
        ),
    )
    assert r_already_ok.status_code == 409

    # Replay own DISPATCH_FAILED lead_a2 -> 200 OK, preserves delivery_id
    r_replay = await client.post(
        f"/v1/leads/{lead_a2}/replay",
        headers=_api_auth_headers(
            tenant=tenant_a,
            method="POST",
            path=f"/v1/leads/{lead_a2}/replay",
            extra={"X-Correlation-ID": "corr-api-replay"},
        ),
    )
    assert r_replay.status_code == 200
    rep = r_replay.json()
    assert rep["lead_id"] == str(lead_a2)
    assert rep["delivery_id"] == f"dlv_{tenant_a.id}_{lead_a2}"
    assert rep["status"] == "DISPATCH_PENDING"
    assert rep["correlation_id"] == "corr-api-replay"

    # Verify Tenant B's lead_b1 remained untouched in DISPATCH_FAILED
    async with tenant_transaction(tenant_b.id, app_factory) as session:
        b_lead = (await session.execute(select(Lead).where(Lead.id == lead_b1))).scalar_one()
        assert b_lead.status == "DISPATCH_FAILED"
