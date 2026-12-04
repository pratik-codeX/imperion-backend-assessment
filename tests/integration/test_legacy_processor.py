import asyncio
import json
import os
import time
import uuid

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.config import Settings
from app.database import build_engine, build_sessionmaker, tenant_transaction
from app.models import Lead, LeadNote, OutboxEvent, Tenant
from app.services.legacy_processor import process_legacy_lead_forward


def _get_urls() -> tuple[str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url


@pytest_asyncio.fixture
async def legacy_env():
    migration_url, runtime_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=10, max_overflow=10)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"legacy-a-{suffix}",
        name="Legacy Alpha",
        webhook_secret=f"legacy-secret-a-{suffix}",
        crm_webhook_url="http://crm.mock/leads",
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"legacy-b-{suffix}",
        name="Legacy Beta",
        webhook_secret=f"legacy-secret-b-{suffix}",
        crm_webhook_url="http://crm.mock/leads",
    )

    async with admin_factory() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    try:
        yield tenant_a, tenant_b, app_factory
    finally:
        async with admin_factory() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                    {"a": tenant_a.id, "b": tenant_b.id},
                )
        await app_engine.dispose()
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_legacy_processor_isolates_tenants_and_loads_notes_without_missing_greenlet(
    legacy_env,
) -> None:
    tenant_a, tenant_b, app_factory = legacy_env
    shared_ext = f"legacy-shared-{uuid.uuid4().hex[:6]}"

    async with app_factory() as session_a:
        res_a = await process_legacy_lead_forward(
            session_a,
            tenant_a.id,
            {
                "external_lead_id": shared_ext,
                "name": "Alice Legacy",
                "company": "Alpha",
                "email": "alice@alpha.example",
                "message": "Hello",
            },
            correlation_id="corr-leg-a",
        )

    # Attach a LeadNote to Tenant A's lead, then run again to verify eager-load (no MissingGreenlet)
    async with tenant_transaction(tenant_a.id, app_factory) as session:
        session.add(
            LeadNote(
                tenant_id=tenant_a.id,
                lead_id=uuid.UUID(res_a["lead_id"]),
                content="Eager loaded note",
            )
        )

    captured_bodies: list[dict] = []

    def _capture_crm(request: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"status": "synced"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_capture_crm)) as http_client:
        async with app_factory() as session_a2:
            res_a2 = await process_legacy_lead_forward(
                session_a2,
                tenant_a.id,
                {
                    "external_lead_id": shared_ext,
                    "name": "Alice Legacy",
                    "company": "Alpha",
                    "email": "alice@alpha.example",
                    "message": "Hello",
                },
                correlation_id="corr-leg-a2",
                dispatch_immediately=True,
                http_client=http_client,
            )
    assert res_a2["lead_id"] == res_a["lead_id"]
    assert res_a2["forwarded"] is True
    assert captured_bodies[0]["notes"] == ["Eager loaded note"]

    # Tenant B using the same external_lead_id must create its OWN lead, never overwrite Tenant A
    async with app_factory() as session_b:
        res_b = await process_legacy_lead_forward(
            session_b,
            tenant_b.id,
            {
                "external_lead_id": shared_ext,
                "name": "Bob Legacy",
                "company": "Beta",
                "email": "bob@beta.example",
                "message": "Beta msg",
            },
            correlation_id="corr-leg-b",
        )
    assert res_b["lead_id"] != res_a["lead_id"]
    assert res_b["forwarded"] is False
    assert res_b["queued"] is True

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        lead_a = (await session.execute(select(Lead))).scalar_one()
        outbox_a = (await session.execute(select(OutboxEvent))).scalar_one()
        assert lead_a.name == "Alice Legacy"
        assert outbox_a.status == "DISPATCHED"


@pytest.mark.asyncio
async def test_legacy_processor_concurrent_safety_nonblocking_httpx_and_honest_failure(
    legacy_env,
) -> None:
    tenant_a, _, app_factory = legacy_env
    payload = {
        "external_lead_id": f"legacy-race-{uuid.uuid4().hex[:6]}",
        "name": "Concurrent User",
        "company": "Race Co",
        "email": "race@co.example",
        "message": "Burst",
    }

    async def _invoke():
        async with app_factory() as session:
            return await process_legacy_lead_forward(
                session, tenant_a.id, payload, correlation_id="corr-leg-burst"
            )

    results = await asyncio.gather(*[_invoke() for _ in range(10)])
    assert len({r["lead_id"] for r in results}) == 1

    # Immediate async CRM failure must return forwarded=False (not lie with forwarded=True)
    # and must send X-Delivery-ID without blocking the event loop
    captured_headers: list[dict[str, str]] = []

    async def _slow_503(request: httpx.Request) -> httpx.Response:
        captured_headers.append(dict(request.headers))
        await asyncio.sleep(0.2)
        return httpx.Response(503, json={"error": "service_unavailable"})

    t0 = time.monotonic()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_slow_503)) as http_client:
        async with app_factory() as session:
            tick = asyncio.create_task(asyncio.sleep(0.05))
            forward_task = asyncio.create_task(
                process_legacy_lead_forward(
                    session,
                    tenant_a.id,
                    {
                        "external_lead_id": f"legacy-fail-{uuid.uuid4().hex[:6]}",
                        "name": "Fail User",
                        "company": "Fail Co",
                        "email": "fail@co.example",
                        "message": "Check failure",
                    },
                    correlation_id="corr-leg-fail",
                    dispatch_immediately=True,
                    http_client=http_client,
                )
            )
            await tick
            # Event loop remained responsive while CRM HTTP slept 200ms
            assert not forward_task.done()
            res_fail = await forward_task
    assert time.monotonic() - t0 >= 0.2
    assert res_fail["forwarded"] is False
    assert res_fail["crm_response"] is None
    assert "x-delivery-id" in captured_headers[0]
    assert captured_headers[0]["x-correlation-id"] == "corr-leg-fail"
