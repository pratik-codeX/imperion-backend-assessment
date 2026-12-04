import asyncio
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import pytest_asyncio
import redis
from sqlalchemy import select, text

from app.config import Settings
from app.database import build_engine, build_sessionmaker, tenant_transaction
from app.models import Lead, OutboxEvent, Tenant
from app.services.crm_dispatcher import (
    dispatch_crm_outbox_event,
    replay_failed_crm_delivery,
)


def _get_urls() -> tuple[str, str, str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    redis_url = os.environ.get("CELERY_BROKER_URL") or os.environ.get("REDIS_URL") or loaded.effective_celery_broker_url
    mock_crm_url = os.environ.get("MOCK_CRM_URL") or "http://127.0.0.1:8001/mock-crm/leads"
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url, redis_url, mock_crm_url


@pytest_asyncio.fixture
async def crm_env():
    migration_url, runtime_url, redis_url, mock_crm_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=8, max_overflow=8)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"crm-a-{suffix}",
        name="CRM Alpha",
        webhook_secret=f"crm-secret-a-{suffix}",
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"crm-b-{suffix}",
        name="CRM Beta",
        webhook_secret=f"crm-secret-b-{suffix}",
    )

    async with admin_factory() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    dlq_key = f"dlq:crm_test:{suffix}"
    cfg = Settings(
        _env_file=None,
        DATABASE_URL=runtime_url,
        REDIS_URL=redis_url,
        CELERY_BROKER_URL=redis_url,
        MOCK_CRM_URL=mock_crm_url,
        CRM_DLQ_REDIS_KEY=dlq_key,
        OUTBOX_LOCK_LEASE_SECONDS=90,
        CRM_HTTP_TIMEOUT_SECONDS=10.0,
        CRM_RETRY_BASE_DELAY_SECONDS=0.01,
    )
    r_client = redis.Redis.from_url(redis_url)
    try:
        yield tenant_a, tenant_b, app_factory, cfg, r_client
    finally:
        r_client.delete(dlq_key)
        r_client.close()
        async with admin_factory() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                    {"a": tenant_a.id, "b": tenant_b.id},
                )
        await app_engine.dispose()
        await admin_engine.dispose()


async def _seed_crm_outbox(
    app_factory,
    tenant_id: uuid.UUID,
    *,
    target_url: str,
    max_attempts: int = 5,
    correlation_id: str = "corr-crm",
) -> tuple[uuid.UUID, uuid.UUID, str]:
    lead_id = uuid.uuid4()
    outbox_id = uuid.uuid4()
    delivery_id = f"dlv_{tenant_id}_{lead_id}"
    async with tenant_transaction(tenant_id, app_factory) as session:
        session.add(
            Lead(
                id=lead_id,
                tenant_id=tenant_id,
                external_lead_id=f"crm-ext-{lead_id.hex[:8]}",
                name="CRM Lead",
                company="CRM Corp",
                email="crm@corp.example",
                message="Sync me",
                correlation_id=correlation_id,
                status="DISPATCH_PENDING",
            )
        )
        await session.flush()
        session.add(
            OutboxEvent(
                id=outbox_id,
                tenant_id=tenant_id,
                lead_id=lead_id,
                delivery_id=delivery_id,
                event_type="CRM_DELIVERY",
                target_url=target_url,
                payload={"lead_id": str(lead_id), "tenant_id": str(tenant_id)},
                correlation_id=correlation_id,
                status="DISPATCH_PENDING",
                max_attempts=max_attempts,
            )
        )
    return lead_id, outbox_id, delivery_id


@pytest.mark.asyncio
async def test_mock_crm_503_retries_recover_on_attempt_3_with_zero_conflicts(crm_env) -> None:
    tenant_a, _, app_factory, cfg, _ = crm_env
    stats_url = cfg.MOCK_CRM_URL.rsplit("/mock-crm/", 1)[0] + "/mock-crm/stats"
    async with httpx.AsyncClient() as client:
        before_stats = (await client.get(stats_url)).json()

    corr_id = f"corr-503-{uuid.uuid4().hex[:8]}"
    lead_id, outbox_id, delivery_id = await _seed_crm_outbox(
        app_factory,
        tenant_a.id,
        target_url=cfg.MOCK_CRM_URL,
        max_attempts=5,
        correlation_id=corr_id,
    )

    # Attempt 1 -> 503
    r1 = await dispatch_crm_outbox_event(
        outbox_id=outbox_id,
        tenant_id=tenant_a.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert r1.status == "DISPATCH_PENDING"
    assert r1.attempts == 1
    assert r1.http_status == 503
    assert r1.should_retry is True
    assert r1.delivery_id == delivery_id

    # Attempt 2 -> 503
    r2 = await dispatch_crm_outbox_event(
        outbox_id=outbox_id,
        tenant_id=tenant_a.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert r2.status == "DISPATCH_PENDING"
    assert r2.attempts == 2
    assert r2.http_status == 503
    assert r2.should_retry is True

    # Attempt 3 -> 200 OK
    r3 = await dispatch_crm_outbox_event(
        outbox_id=outbox_id,
        tenant_id=tenant_a.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert r3.status == "DISPATCHED"
    assert r3.attempts == 3
    assert r3.http_status == 200
    assert r3.should_retry is False

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        lead = (await session.execute(select(Lead).where(Lead.id == lead_id))).scalar_one()
        ev = (await session.execute(select(OutboxEvent).where(OutboxEvent.id == outbox_id))).scalar_one()
        assert lead.status == "DISPATCHED"
        assert ev.status == "DISPATCHED"
        assert ev.dispatched_at is not None
        assert ev.locked_at is None

    async with httpx.AsyncClient() as client:
        after_stats = (await client.get(stats_url)).json()
    assert after_stats["duplicate_conflicts"] == before_stats["duplicate_conflicts"]


@pytest.mark.asyncio
async def test_concurrent_crm_dispatch_prevents_simultaneous_duplicate_send(crm_env) -> None:
    tenant_a, _, app_factory, cfg, _ = crm_env
    lead_id, outbox_id, delivery_id = await _seed_crm_outbox(
        app_factory,
        tenant_a.id,
        target_url="http://crm.mock/leads",
    )

    sent_headers: list[tuple[str, str]] = []

    async def _slow_crm(request: httpx.Request) -> httpx.Response:
        sent_headers.append(
            (request.headers.get("X-Delivery-ID", ""), request.headers.get("X-Correlation-ID", ""))
        )
        await asyncio.sleep(0.25)
        return httpx.Response(200, json={"status": "synced"})

    transport = httpx.MockTransport(_slow_crm)
    async with httpx.AsyncClient(transport=transport) as http_client:
        res_a, res_b = await asyncio.gather(
            dispatch_crm_outbox_event(
                outbox_id=outbox_id,
                tenant_id=tenant_a.id,
                correlation_id="corr-race",
                session_factory=app_factory,
                http_client=http_client,
                worker_id="crm-w1",
                app_settings=cfg,
            ),
            dispatch_crm_outbox_event(
                outbox_id=outbox_id,
                tenant_id=tenant_a.id,
                correlation_id="corr-race",
                session_factory=app_factory,
                http_client=http_client,
                worker_id="crm-w2",
                app_settings=cfg,
            ),
        )

    assert len(sent_headers) == 1
    assert sent_headers[0] == (delivery_id, "corr-race")
    statuses = sorted([res_a.skipped, res_b.skipped])
    assert statuses == [False, True]


@pytest.mark.asyncio
async def test_crm_permanent_failure_dlq_and_tenant_authorized_replay(crm_env) -> None:
    tenant_a, tenant_b, app_factory, cfg, r_client = crm_env
    lead_id, outbox_id, delivery_id = await _seed_crm_outbox(
        app_factory,
        tenant_a.id,
        target_url=cfg.MOCK_CRM_URL,
        max_attempts=2,
        correlation_id="corr-fail-replay",
    )

    # 2 attempts of 503 hit max_attempts=2 -> DISPATCH_FAILED + DLQ
    await dispatch_crm_outbox_event(
        outbox_id=outbox_id,
        tenant_id=tenant_a.id,
        correlation_id="corr-fail-replay",
        session_factory=app_factory,
        app_settings=cfg,
    )
    failed = await dispatch_crm_outbox_event(
        outbox_id=outbox_id,
        tenant_id=tenant_a.id,
        correlation_id="corr-fail-replay",
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert failed.status == "DISPATCH_FAILED"
    assert failed.should_retry is False
    assert r_client.llen(cfg.CRM_DLQ_REDIS_KEY) == 1

    # Tenant B cannot replay Tenant A's failed delivery
    cross_replay = await replay_failed_crm_delivery(
        lead_id=lead_id,
        tenant_id=tenant_b.id,
        correlation_id="corr-cross",
        session_factory=app_factory,
    )
    assert cross_replay is None

    # Tenant A replays -> preserves exact same delivery_id, 3rd attempt hits mock-crm 200 OK
    replayed = await replay_failed_crm_delivery(
        lead_id=lead_id,
        tenant_id=tenant_a.id,
        correlation_id="corr-replay-ok",
        session_factory=app_factory,
    )
    assert replayed is not None
    assert replayed.delivery_id == delivery_id
    assert replayed.status == "DISPATCH_PENDING"

    r_ok = await dispatch_crm_outbox_event(
        outbox_id=outbox_id,
        tenant_id=tenant_a.id,
        correlation_id="corr-replay-ok",
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert r_ok.status == "DISPATCHED"
    assert r_ok.http_status == 200
    assert r_ok.delivery_id == delivery_id


@pytest.mark.asyncio
async def test_crash_recovery_expired_lease_and_409_handling(crm_env) -> None:
    tenant_a, _, app_factory, cfg, _ = crm_env
    lead_id, outbox_id, delivery_id = await _seed_crm_outbox(
        app_factory,
        tenant_a.id,
        target_url="http://crm.mock/leads",
    )

    # 1. Simulate crashed worker holding expired lock after 1 prior attempt (crash after CRM 200)
    async with tenant_transaction(tenant_a.id, app_factory) as session:
        ev = (await session.execute(select(OutboxEvent).where(OutboxEvent.id == outbox_id))).scalar_one()
        ev.attempts = 1
        ev.locked_by = "dead-worker"
        ev.locked_at = datetime.now(timezone.utc) - timedelta(seconds=120)

    transport_409_dup = httpx.MockTransport(
        lambda req: httpx.Response(409, json={"error": "duplicate_delivery_detected"})
    )
    async with httpx.AsyncClient(transport=transport_409_dup) as http_client:
        res = await dispatch_crm_outbox_event(
            outbox_id=outbox_id,
            tenant_id=tenant_a.id,
            correlation_id="corr-409-recover",
            session_factory=app_factory,
            http_client=http_client,
            worker_id="recovery-worker",
            app_settings=cfg,
        )
    assert res.status == "DISPATCHED"

    # 2. Unrelated 409 on first attempt (prior_attempts == 0) must NOT be marked DISPATCHED
    _, outbox_2, _ = await _seed_crm_outbox(
        app_factory,
        tenant_a.id,
        target_url="http://crm.mock/leads",
    )
    transport_409_unrelated = httpx.MockTransport(
        lambda req: httpx.Response(409, json={"error": "email_already_exists_other_record"})
    )
    async with httpx.AsyncClient(transport=transport_409_unrelated) as http_client:
        res_bad = await dispatch_crm_outbox_event(
            outbox_id=outbox_2,
            tenant_id=tenant_a.id,
            correlation_id="corr-409-conflict",
            session_factory=app_factory,
            http_client=http_client,
            worker_id="worker-2",
            app_settings=cfg,
        )
    assert res_bad.status == "DISPATCH_FAILED"
