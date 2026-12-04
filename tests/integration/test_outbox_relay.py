import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.config import Settings
from app.core.security import compute_hmac_sha256
from app.database import (
    build_engine,
    build_sessionmaker,
    get_session_factory,
    tenant_transaction,
)
from app.main import app
from app.models import Lead, OutboxEvent, QualificationResult, Tenant
from app.services.outbox_relay import (
    claim_pending_outbox_events,
    relay_outbox_for_all_tenants,
)
from app.workers.celery_app import celery_app, create_celery_app

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_urls() -> tuple[str, str, str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    redis_url = os.environ.get("CELERY_BROKER_URL") or os.environ.get("REDIS_URL") or loaded.effective_celery_broker_url
    mock_llm_url = os.environ.get("MOCK_LLM_URL") or "http://127.0.0.1:8001/mock-llm/qualify"
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url, redis_url, mock_llm_url


@pytest_asyncio.fixture
async def relay_env():
    migration_url, runtime_url, redis_url, mock_llm_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=10, max_overflow=10)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"relay-a-{suffix}",
        name="Relay Alpha",
        webhook_secret=f"relay-secret-a-{suffix}",
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"relay-b-{suffix}",
        name="Relay Beta",
        webhook_secret=f"relay-secret-b-{suffix}",
    )

    async with admin_factory() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    app.dependency_overrides[get_session_factory] = lambda: app_factory
    cfg = Settings(
        _env_file=None,
        DATABASE_URL=runtime_url,
        REDIS_URL=redis_url,
        CELERY_BROKER_URL=redis_url,
        MOCK_LLM_URL=mock_llm_url,
        OUTBOX_LOCK_LEASE_SECONDS=90,
        OUTBOX_RECONCILE_SLA_SECONDS=30,
    )
    try:
        yield tenant_a, tenant_b, app_factory, cfg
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
async def test_webhook_does_not_call_celery_directly_and_concurrent_relay_claims_once(
    relay_env, monkeypatch
) -> None:
    tenant_a, _, app_factory, cfg = relay_env

    # Prove webhook ingestion does NOT call celery_app.send_task directly
    def _fail_direct_send(*args, **kwargs):
        raise AssertionError("Webhook must not publish directly to Celery broker")

    monkeypatch.setattr(celery_app, "send_task", _fail_direct_send)

    raw_body_1 = json.dumps(
        {
            "external_lead_id": "relay-ext-1",
            "name": "Relay One",
            "company": "Relay Co",
            "email": "r1@relay.example",
            "message": "Demo",
        }
    ).encode("utf-8")
    raw_body_2 = json.dumps(
        {
            "external_lead_id": "relay-ext-2",
            "name": "Relay Two",
            "company": "Relay Co",
            "email": "r2@relay.example",
            "message": "Pricing",
        }
    ).encode("utf-8")

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        for body in (raw_body_1, raw_body_2):
            sig = compute_hmac_sha256(body, tenant_a.webhook_secret)
            resp = await client.post(
                f"/v1/webhooks/{tenant_a.slug}/leads",
                content=body,
                headers={
                    "Content-Type": "application/json",
                    "X-Imperion-Signature": f"sha256={sig}",
                },
            )
            assert resp.status_code == 202

    # Two concurrent claim workers compete via FOR UPDATE SKIP LOCKED
    claims_w1, claims_w2 = await asyncio.gather(
        claim_pending_outbox_events(
            tenant_id=tenant_a.id,
            session_factory=app_factory,
            worker_id="relay-w1",
            batch_size=1,
            lock_lease_seconds=cfg.OUTBOX_LOCK_LEASE_SECONDS,
            sla_seconds=cfg.OUTBOX_RECONCILE_SLA_SECONDS,
        ),
        claim_pending_outbox_events(
            tenant_id=tenant_a.id,
            session_factory=app_factory,
            worker_id="relay-w2",
            batch_size=1,
            lock_lease_seconds=cfg.OUTBOX_LOCK_LEASE_SECONDS,
            sla_seconds=cfg.OUTBOX_RECONCILE_SLA_SECONDS,
        ),
    )

    ids_w1 = {c.outbox_id for c in claims_w1}
    ids_w2 = {c.outbox_id for c in claims_w2}
    assert len(ids_w1) == 1
    assert len(ids_w2) == 1
    assert ids_w1.isdisjoint(ids_w2)


@pytest.mark.asyncio
async def test_relay_marks_enqueued_not_dispatched_and_recovers_crash_and_stale(
    relay_env,
) -> None:
    tenant_a, _, app_factory, cfg = relay_env
    lead_id = uuid.uuid4()
    outbox_id = uuid.uuid4()

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        session.add(
            Lead(
                id=lead_id,
                tenant_id=tenant_a.id,
                external_lead_id="relay-crash-1",
                name="Crash Test",
                company="Crash Co",
                email="crash@crash.example",
                message="Test",
                status="INGESTED",
            )
        )
        await session.flush()
        session.add(
            OutboxEvent(
                id=outbox_id,
                tenant_id=tenant_a.id,
                lead_id=lead_id,
                delivery_id=f"qualify:{tenant_a.id}:{lead_id}",
                event_type="LEAD_QUALIFICATION_REQUESTED",
                target_url="http://127.0.0.1:8001/mock-llm/qualify",
                payload={"event_type": "LEAD_QUALIFICATION_REQUESTED", "lead_id": str(lead_id)},
                correlation_id="corr-crash-1",
                status="DISPATCH_PENDING",
            )
        )

    # 1. Publish failure releases claim and keeps DISPATCH_PENDING with error details
    def _failing_send(*args, **kwargs):
        raise ConnectionError("Redis temporary outage")

    stats_err = await relay_outbox_for_all_tenants(
        session_factory=app_factory,
        send_task_fn=_failing_send,
        worker_id="relay-err",
        app_settings=cfg,
    )
    assert stats_err["publish_errors"] >= 1

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        ev = (await session.execute(select(OutboxEvent).where(OutboxEvent.id == outbox_id))).scalar_one()
        assert ev.status == "DISPATCH_PENDING"
        assert ev.locked_at is None
        assert ev.locked_by is None
        assert "Redis temporary outage" in (ev.last_error or "")

    # 2. Simulate crash window: TX1 claims row (locked_at set), task published, TX2 never runs
    t0 = datetime.now(timezone.utc)
    claims = await claim_pending_outbox_events(
        tenant_id=tenant_a.id,
        session_factory=app_factory,
        worker_id="crashed-relay",
        now_utc=t0,
    )
    assert len(claims) == 1
    expected_task_id = claims[0].celery_task_id

    # Before lease expires, another relay cannot steal it
    published_calls: list[tuple[str, str]] = []

    def _recording_send(task_name, *, args, task_id, headers):
        published_calls.append((task_name, task_id))

    await relay_outbox_for_all_tenants(
        session_factory=app_factory,
        send_task_fn=_recording_send,
        worker_id="healthy-relay",
        app_settings=cfg,
        now_utc=t0 + timedelta(seconds=10),
    )
    assert not any(tid == expected_task_id for _, tid in published_calls)

    # After lease expires (91s > 90s), healthy relay re-claims & marks ENQUEUED (not DISPATCHED!)
    await relay_outbox_for_all_tenants(
        session_factory=app_factory,
        send_task_fn=_recording_send,
        worker_id="healthy-relay",
        app_settings=cfg,
        now_utc=t0 + timedelta(seconds=91),
    )
    assert ("app.workers.tasks.qualify_lead", expected_task_id) in published_calls

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        ev = (await session.execute(select(OutboxEvent).where(OutboxEvent.id == outbox_id))).scalar_one()
        assert ev.status == "ENQUEUED"
        assert ev.published_at is not None
        assert ev.celery_task_id == expected_task_id

    # 3. Stale ENQUEUED event past SLA (31s > 30s) is reconciled again
    published_calls.clear()
    await relay_outbox_for_all_tenants(
        session_factory=app_factory,
        send_task_fn=_recording_send,
        worker_id="reconcile-relay",
        app_settings=cfg,
        now_utc=datetime.now(timezone.utc) + timedelta(seconds=cfg.OUTBOX_RECONCILE_SLA_SECONDS + 5),
    )
    assert ("app.workers.tasks.qualify_lead", expected_task_id) in published_calls


@pytest.mark.asyncio
async def test_end_to_end_webhook_to_relay_to_celery_worker_qualification(
    relay_env, tmp_path: Path
) -> None:
    tenant_a, _, app_factory, cfg = relay_env
    migration_url, runtime_url, redis_url, mock_llm_url = _get_urls()
    corr_id = f"corr-e2e-{uuid.uuid4().hex[:8]}"

    raw_body = json.dumps(
        {
            "external_lead_id": "e2e-relay-1",
            "name": "E2E User",
            "company": "E2E Corp",
            "email": "e2e@e2e.example",
            "message": "Ready for enterprise rollout",
        }
    ).encode("utf-8")
    sig = compute_hmac_sha256(raw_body, tenant_a.webhook_secret)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        resp = await client.post(
            f"/v1/webhooks/{tenant_a.slug}/leads",
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": f"sha256={sig}",
                "X-Correlation-ID": corr_id,
            },
        )
    assert resp.status_code == 202
    lead_id = uuid.UUID(resp.json()["lead_id"])

    # Start real Celery worker connected to live Redis + Postgres + mock-llm
    worker_name = f"imperion_relay_{uuid.uuid4().hex[:8]}@localhost"
    log_path = tmp_path / "celery_relay_worker.log"
    env = os.environ.copy()
    env["DATABASE_URL"] = runtime_url
    env["MIGRATION_DATABASE_URL"] = migration_url
    env["CELERY_BROKER_URL"] = redis_url
    env["CELERY_RESULT_BACKEND"] = os.environ.get("CELERY_RESULT_BACKEND") or redis_url
    env["MOCK_LLM_URL"] = mock_llm_url
    env["OPENAI_API_KEY"] = ""

    log_file = log_path.open("w+", encoding="utf-8")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "celery",
            "-A",
            "app.workers.celery_app:celery_app",
            "worker",
            "--pool=solo",
            "--loglevel=info",
            "--without-gossip",
            "--without-mingle",
            "-n",
            worker_name,
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )

    test_app = create_celery_app(
        Settings(
            _env_file=None,
            REDIS_URL=redis_url,
            CELERY_BROKER_URL=redis_url,
            CELERY_RESULT_BACKEND=env["CELERY_RESULT_BACKEND"],
        )
    )

    try:
        ready = False
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log_file.flush()
                pytest.fail(f"Worker exited:\n{log_path.read_text(encoding='utf-8')}")
            if test_app.control.ping(destination=[worker_name], timeout=1.0):
                ready = True
                break
            time.sleep(0.5)
        assert ready is True

        # Trigger outbox relay (same function Beat executes)
        stats = await relay_outbox_for_all_tenants(
            session_factory=app_factory,
            send_task_fn=test_app.send_task,
            worker_id="test-beat-relay",
            app_settings=cfg,
        )
        assert stats["enqueued"] >= 1

        # Wait for worker to execute qualify_lead and commit QualificationResult + CRM outbox
        qualified = False
        wait_deadline = time.monotonic() + 15.0
        while time.monotonic() < wait_deadline:
            async with tenant_transaction(tenant_a.id, app_factory) as session:
                qual = (
                    await session.execute(
                        select(QualificationResult).where(
                            QualificationResult.lead_id == lead_id
                        )
                    )
                ).scalar_one_or_none()
                if qual is not None:
                    qualified = True
                    break
            await asyncio.sleep(0.3)

        assert qualified is True

        async with tenant_transaction(tenant_a.id, app_factory) as session:
            lead = (await session.execute(select(Lead).where(Lead.id == lead_id))).scalar_one()
            events = (
                await session.execute(
                    select(OutboxEvent).where(OutboxEvent.lead_id == lead_id)
                )
            ).scalars().all()
            by_type = {e.event_type: e for e in events}
            assert lead.status == "DISPATCH_PENDING"
            assert by_type["LEAD_QUALIFICATION_REQUESTED"].status == "DISPATCHED"
            assert by_type["CRM_DELIVERY"].status == "DISPATCH_PENDING"
            assert by_type["CRM_DELIVERY"].delivery_id == f"dlv_{tenant_a.id}_{lead_id}"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        test_app.close()
        log_file.close()
