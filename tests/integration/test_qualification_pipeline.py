import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
import redis
from sqlalchemy import select, text

from app.config import Settings
from app.database import (
    build_engine,
    build_sessionmaker,
    tenant_transaction,
)
from app.models import Lead, LeadNote, OutboxEvent, QualificationResult, Tenant
from app.schemas.qualification import TransientLLMError
from app.services.llm_client import LLMClient
from app.services.qualification import qualify_lead_for_tenant
from app.workers.celery_app import create_celery_app

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_test_urls() -> tuple[str, str, str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    redis_url = os.environ.get("CELERY_BROKER_URL") or os.environ.get("REDIS_URL") or loaded.effective_celery_broker_url
    mock_llm_url = os.environ.get("MOCK_LLM_URL") or "http://127.0.0.1:8001/mock-llm/qualify"
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url, redis_url, mock_llm_url


@pytest_asyncio.fixture
async def qual_env():
    migration_url, runtime_url, redis_url, mock_llm_url = _get_test_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=6, max_overflow=4)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"qual-a-{suffix}",
        name="Qual Alpha",
        webhook_secret=f"qual-secret-a-{suffix}",
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"qual-b-{suffix}",
        name="Qual Beta",
        webhook_secret=f"qual-secret-b-{suffix}",
    )

    async with admin_factory() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    dlq_key = f"dlq:test:{suffix}"
    cfg = Settings(
        _env_file=None,
        DATABASE_URL=runtime_url,
        REDIS_URL=redis_url,
        CELERY_BROKER_URL=redis_url,
        MOCK_LLM_URL=mock_llm_url,
        OPENAI_API_KEY="",
        DLQ_REDIS_KEY=dlq_key,
        LLM_MAX_SELF_CORRECTION_ATTEMPTS=2,
        LLM_MAX_TRANSIENT_RETRIES=2,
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


async def _seed_ingested_lead(
    app_factory,
    tenant_id: uuid.UUID,
    *,
    external_lead_id: str,
    message: str = "Looking for enterprise demo",
    correlation_id: str = "corr-seed",
) -> uuid.UUID:
    lead_id = uuid.uuid4()
    async with tenant_transaction(tenant_id, app_factory) as session:
        session.add(
            Lead(
                id=lead_id,
                tenant_id=tenant_id,
                external_lead_id=external_lead_id,
                name="Sam Buyer",
                company="Buyer Corp",
                email="sam@buyer.example",
                message=message,
                source_metadata={"channel": "web"},
                correlation_id=correlation_id,
                status="INGESTED",
            )
        )
        await session.flush()
        session.add(
            LeadNote(
                tenant_id=tenant_id,
                lead_id=lead_id,
                content="Inbound priority note",
            )
        )
        session.add(
            OutboxEvent(
                tenant_id=tenant_id,
                lead_id=lead_id,
                delivery_id=f"qualify:{tenant_id}:{lead_id}",
                target_url="http://127.0.0.1:8001/mock-llm/qualify",
                payload={"event_type": "LEAD_QUALIFICATION_REQUESTED", "lead_id": str(lead_id)},
                correlation_id=correlation_id,
                status="DISPATCH_PENDING",
            )
        )
    return lead_id


@pytest.mark.asyncio
async def test_mock_llm_qualification_commits_atomically_and_is_idempotent(qual_env) -> None:
    tenant_a, tenant_b, app_factory, cfg, _ = qual_env
    corr_id = f"corr-ok-{uuid.uuid4().hex[:8]}"
    lead_id = await _seed_ingested_lead(
        app_factory,
        tenant_a.id,
        external_lead_id="qual-happy-1",
        correlation_id=corr_id,
    )

    # Cross-tenant RLS check: Tenant B cannot qualify Tenant A's lead
    cross = await qualify_lead_for_tenant(
        lead_id=lead_id,
        tenant_id=tenant_b.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert cross.status == "NOT_FOUND"
    assert cross.skipped_duplicate is True

    # Real call to live mock-llm container (handles occasional %7 malformed response via self-correction too!)
    outcome = await qualify_lead_for_tenant(
        lead_id=lead_id,
        tenant_id=tenant_a.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert outcome.skipped_duplicate is False
    assert outcome.status == "DISPATCH_PENDING"
    assert outcome.score == 85
    assert outcome.tier == "HOT"
    assert outcome.crm_outbox_id is not None

    # Second call (duplicate delivery) skips LLM and preserves single QualificationResult & CRM outbox
    dup = await qualify_lead_for_tenant(
        lead_id=lead_id,
        tenant_id=tenant_a.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert dup.skipped_duplicate is True
    assert dup.status == "DISPATCH_PENDING"

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        lead = (await session.execute(select(Lead).where(Lead.id == lead_id))).scalar_one()
        quals = (await session.execute(select(QualificationResult))).scalars().all()
        outbox = (await session.execute(select(OutboxEvent))).scalars().all()

        assert lead.status == "DISPATCH_PENDING"
        assert len(quals) == 1
        assert quals[0].score == 85
        assert quals[0].tier == "HOT"
        assert len(outbox) == 2

        by_dlv = {e.delivery_id: e for e in outbox}
        assert by_dlv[f"qualify:{tenant_a.id}:{lead_id}"].status == "DISPATCHED"
        crm_ev = by_dlv[f"dlv_{tenant_a.id}_{lead_id}"]
        assert crm_ev.status == "DISPATCH_PENDING"
        assert crm_ev.payload["qualification"]["score"] == 85
        assert crm_ev.payload["notes"] == ["Inbound priority note"]
        assert crm_ev.correlation_id == corr_id


@pytest.mark.asyncio
async def test_malformed_mock_llm_payload_exhausts_self_correction_and_routes_dlq(qual_env) -> None:
    tenant_a, _, app_factory, cfg, r_client = qual_env
    corr_id = f"corr-bad-{uuid.uuid4().hex[:8]}"
    lead_id = await _seed_ingested_lead(
        app_factory,
        tenant_a.id,
        external_lead_id="qual-poison-1",
        message="Please qualify TRIGGER_MALFORMED_JSON",
        correlation_id=corr_id,
    )

    outcome = await qualify_lead_for_tenant(
        lead_id=lead_id,
        tenant_id=tenant_a.id,
        correlation_id=corr_id,
        session_factory=app_factory,
        app_settings=cfg,
    )
    assert outcome.status == "FAILED_PERMANENT"

    async with tenant_transaction(tenant_a.id, app_factory) as session:
        lead = (await session.execute(select(Lead).where(Lead.id == lead_id))).scalar_one()
        quals = (await session.execute(select(QualificationResult))).scalars().all()
        qual_intent = (
            await session.execute(
                select(OutboxEvent).where(
                    OutboxEvent.delivery_id == f"qualify:{tenant_a.id}:{lead_id}"
                )
            )
        ).scalar_one()

        assert lead.status == "FAILED_PERMANENT"
        assert lead.failed_at is not None
        assert lead.failure_diagnostics is not None
        assert lead.failure_diagnostics["error_type"] == "MalformedLLMOutputError"
        assert lead.failure_diagnostics["attempts"] == 3  # 1 initial + 2 self-corrections
        assert lead.failure_diagnostics["correlation_id"] == corr_id
        assert quals == []
        assert qual_intent.status == "DISPATCH_FAILED"

    dlq_entries = r_client.lrange(cfg.DLQ_REDIS_KEY, 0, -1)
    assert len(dlq_entries) == 1
    dlq_data = json.loads(dlq_entries[0])
    assert dlq_data["lead_id"] == str(lead_id)
    assert dlq_data["tenant_id"] == str(tenant_a.id)
    assert dlq_data["error_type"] == "MalformedLLMOutputError"


@pytest.mark.asyncio
async def test_transient_llm_retry_and_exhaustion(qual_env) -> None:
    tenant_a, _, app_factory, cfg, r_client = qual_env
    corr_id = f"corr-trans-{uuid.uuid4().hex[:8]}"
    lead_id = await _seed_ingested_lead(
        app_factory,
        tenant_a.id,
        external_lead_id="qual-transient-1",
        correlation_id=corr_id,
    )

    transport_503 = httpx.MockTransport(lambda req: httpx.Response(503, json={"error": "busy"}))
    async with httpx.AsyncClient(transport=transport_503) as http_client:
        # First transient attempt raises TransientLLMError for Celery backoff retry
        with pytest.raises(TransientLLMError):
            await qualify_lead_for_tenant(
                lead_id=lead_id,
                tenant_id=tenant_a.id,
                correlation_id=corr_id,
                session_factory=app_factory,
                llm_client=LLMClient(cfg),
                http_client=http_client,
                app_settings=cfg,
                current_retry_count=0,
                max_transient_retries=2,
            )

        # When max_transient_retries is reached, marks FAILED_PERMANENT + DLQ
        outcome = await qualify_lead_for_tenant(
            lead_id=lead_id,
            tenant_id=tenant_a.id,
            correlation_id=corr_id,
            session_factory=app_factory,
            llm_client=LLMClient(cfg),
            http_client=http_client,
            app_settings=cfg,
            current_retry_count=2,
            max_transient_retries=2,
        )

    assert outcome.status == "FAILED_PERMANENT"
    async with tenant_transaction(tenant_a.id, app_factory) as session:
        lead = (await session.execute(select(Lead).where(Lead.id == lead_id))).scalar_one()
        assert lead.status == "FAILED_PERMANENT"
        assert lead.failure_diagnostics["error_type"] == "TransientLLMErrorExhausted"
    assert r_client.llen(cfg.DLQ_REDIS_KEY) == 1


@pytest.mark.asyncio
async def test_real_celery_worker_runs_qualify_lead_end_to_end(qual_env, tmp_path: Path) -> None:
    tenant_a, _, app_factory, cfg, _ = qual_env
    migration_url, runtime_url, redis_url, mock_llm_url = _get_test_urls()
    corr_id = f"corr-worker-{uuid.uuid4().hex[:8]}"
    lead_id = await _seed_ingested_lead(
        app_factory,
        tenant_a.id,
        external_lead_id="qual-worker-1",
        correlation_id=corr_id,
    )

    worker_name = f"imperion_qual_{uuid.uuid4().hex[:8]}@localhost"
    log_path = tmp_path / "celery_qual_worker.log"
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
                pytest.fail(f"Worker exited prematurely:\n{log_path.read_text(encoding='utf-8')}")
            if test_app.control.ping(destination=[worker_name], timeout=1.0):
                ready = True
                break
            time.sleep(0.5)
        assert ready is True

        res = test_app.send_task(
            "app.workers.tasks.qualify_lead",
            args=[str(lead_id), str(tenant_a.id), corr_id],
            headers={"correlation_id": corr_id},
        )
        result_payload = res.get(timeout=20)
        assert result_payload["status"] == "DISPATCH_PENDING"
        assert result_payload["score"] == 85
        assert result_payload["tier"] == "HOT"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        test_app.close()
        log_file.close()
