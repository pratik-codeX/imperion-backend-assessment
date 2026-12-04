import asyncio
import json
import logging
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.config import Settings
from app.core.logging import StructuredJsonFormatter
from app.core.security import build_canonical_api_message, compute_hmac_sha256
from app.database import build_engine, build_sessionmaker, get_session_factory, tenant_transaction
from app.main import app
from app.models import Lead, Tenant
from app.workers.celery_app import create_celery_app

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_urls() -> tuple[str, str, str, str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    redis_url = os.environ.get("CELERY_BROKER_URL") or os.environ.get("REDIS_URL") or loaded.effective_celery_broker_url
    mock_llm_url = os.environ.get("MOCK_LLM_URL") or "http://127.0.0.1:8001/mock-llm/qualify"
    mock_crm_url = os.environ.get("MOCK_CRM_URL") or "http://127.0.0.1:8001/mock-crm/leads"
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured")
    return migration_url, runtime_url, redis_url, mock_llm_url, mock_crm_url


@pytest_asyncio.fixture
async def e2e_env():
    migration_url, runtime_url, redis_url, mock_llm_url, mock_crm_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=4, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=8, max_overflow=8)
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    suffix = uuid.uuid4().hex[:8]
    tenant = Tenant(
        id=uuid.uuid4(),
        slug=f"e2e-{suffix}",
        name="E2E Tenant",
        webhook_secret=f"e2e-secret-{suffix}",
        crm_webhook_url=mock_crm_url,
    )
    async with admin_factory() as session:
        async with session.begin():
            session.add(tenant)

    app.dependency_overrides[get_session_factory] = lambda: app_factory
    try:
        yield tenant, app_factory, migration_url, runtime_url, redis_url, mock_llm_url, mock_crm_url
    finally:
        app.dependency_overrides.clear()
        async with admin_factory() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM tenants WHERE id = :id"), {"id": tenant.id}
                )
        await app_engine.dispose()
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_full_end_to_end_pipeline_with_beat_worker_and_correlation_logs(
    e2e_env, tmp_path: Path, caplog
) -> None:
    tenant, app_factory, migration_url, runtime_url, redis_url, mock_llm_url, mock_crm_url = e2e_env
    corr_id = f"corr-full-e2e-{uuid.uuid4().hex[:8]}"

    raw_body = json.dumps(
        {
            "external_lead_id": f"full-e2e-{uuid.uuid4().hex[:6]}",
            "name": "Full Pipeline User",
            "company": "Imperion E2E",
            "email": "full@imperion-e2e.example",
            "message": "Need immediate pricing",
            "source_metadata": {"campaign": "e2e"},
        }
    ).encode("utf-8")
    sig = compute_hmac_sha256(raw_body, tenant.webhook_secret)

    # Start real Celery Worker + Celery Beat subprocesses configured with fast Beat & backoff
    worker_name = f"imperion_e2e_{uuid.uuid4().hex[:8]}@localhost"
    worker_log_path = tmp_path / "e2e_worker.log"
    beat_log_path = tmp_path / "e2e_beat.log"
    beat_schedule_path = tmp_path / "celerybeat-schedule"

    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["DATABASE_URL"] = runtime_url
    env["MIGRATION_DATABASE_URL"] = migration_url
    env["CELERY_BROKER_URL"] = redis_url
    env["CELERY_RESULT_BACKEND"] = os.environ.get("CELERY_RESULT_BACKEND") or redis_url
    env["MOCK_LLM_URL"] = mock_llm_url
    env["MOCK_CRM_URL"] = mock_crm_url
    env["OPENAI_API_KEY"] = ""
    env["OUTBOX_BEAT_INTERVAL_SECONDS"] = "1.0"
    env["CRM_RETRY_BASE_DELAY_SECONDS"] = "0.2"
    env["LLM_RETRY_BASE_DELAY_SECONDS"] = "0.2"

    worker_log = worker_log_path.open("w+", encoding="utf-8")
    beat_log = beat_log_path.open("w+", encoding="utf-8")

    worker_proc = subprocess.Popen(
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
        stdout=worker_log,
        stderr=subprocess.STDOUT,
    )
    beat_proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "celery",
            "-A",
            "app.workers.celery_app:celery_app",
            "beat",
            "--loglevel=info",
            "--max-interval=2",
            "-s",
            str(beat_schedule_path),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=beat_log,
        stderr=subprocess.STDOUT,
    )

    test_celery = create_celery_app(
        Settings(
            _env_file=None,
            REDIS_URL=redis_url,
            CELERY_BROKER_URL=redis_url,
            CELERY_RESULT_BACKEND=env["CELERY_RESULT_BACKEND"],
        )
    )

    try:
        ready = False
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            if worker_proc.poll() is not None:
                worker_log.flush()
                pytest.fail(f"Worker exited:\n{worker_log_path.read_text(encoding='utf-8')}")
            if beat_proc.poll() is not None:
                beat_log.flush()
                pytest.fail(f"Beat exited:\n{beat_log_path.read_text(encoding='utf-8')}")
            if test_celery.control.ping(destination=[worker_name], timeout=1.0):
                ready = True
                break
            time.sleep(0.25)
        if not ready:
            worker_log.flush()
            beat_log.flush()
            pytest.fail(
                "E2E worker did not respond to control.ping within 30s\n"
                f"Worker log:\n{worker_log_path.read_text(encoding='utf-8')}\n"
                f"Beat log:\n{beat_log_path.read_text(encoding='utf-8')}"
            )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            with caplog.at_level(logging.INFO):
                t_start = time.monotonic()
                wh_resp = await client.post(
                    f"/v1/webhooks/{tenant.slug}/leads",
                    content=raw_body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Imperion-Signature": f"sha256={sig}",
                        "X-Correlation-ID": corr_id,
                    },
                )
                edge_ms = (time.monotonic() - t_start) * 1000.0
                assert wh_resp.status_code == 202
                assert wh_resp.headers.get("X-Correlation-ID") == corr_id
                lead_id = uuid.UUID(wh_resp.json()["lead_id"])
                assert edge_ms >= 0.0

            # Poll GET /v1/leads/{lead_id} until Beat -> Worker -> LLM -> CRM (503 x2 -> 200) completes!
            final_data = None
            e2e_deadline = time.monotonic() + 45.0
            while time.monotonic() < e2e_deadline:
                ts = str(int(time.time()))
                path = f"/v1/leads/{lead_id}"
                canonical = build_canonical_api_message(
                    method="GET",
                    path=path,
                    query="",
                    timestamp=ts,
                    raw_body=b"",
                )
                api_sig = compute_hmac_sha256(canonical, tenant.webhook_secret)
                get_resp = await client.get(
                    path,
                    headers={
                        "X-Imperion-Tenant": tenant.slug,
                        "X-Imperion-Timestamp": ts,
                        "X-Imperion-Signature": f"sha256={api_sig}",
                    },
                )
                assert get_resp.status_code == 200
                candidate = get_resp.json()
                if candidate["status"] == "DISPATCHED":
                    final_data = candidate
                    break
                await asyncio.sleep(0.5)

        if final_data is None:
            worker_log.flush()
            beat_log.flush()
            pytest.fail(
                "End-to-end pipeline did not reach DISPATCHED within 45s\n"
                f"Worker log:\n{worker_log_path.read_text(encoding='utf-8')}\n"
                f"Beat log:\n{beat_log_path.read_text(encoding='utf-8')}"
            )
        assert final_data["correlation_id"] == corr_id
        assert final_data["qualification"]["score"] == 85
        assert final_data["qualification"]["tier"] == "HOT"
        assert final_data["delivery"]["status"] == "DISPATCHED"
        assert final_data["delivery"]["attempts"] == 3
        assert final_data["delivery"]["delivery_id"] == f"dlv_{tenant.id}_{lead_id}"

        # Verify structured JSON logs captured in API & Worker contain correlation_id, tenant_id, lead_id, event
        formatter = StructuredJsonFormatter()
        api_json_logs = [json.loads(formatter.format(rec)) for rec in caplog.records]
        ingest_logs = [
            entry
            for entry in api_json_logs
            if entry.get("event") == "webhook.lead_ingested"
            and entry.get("correlation_id") == corr_id
        ]
        assert len(ingest_logs) == 1
        assert ingest_logs[0]["tenant_id"] == str(tenant.id)
        assert ingest_logs[0]["lead_id"] == str(lead_id)

        worker_log.flush()
        worker_log_text = worker_log_path.read_text(encoding="utf-8")
        assert corr_id in worker_log_text
        assert tenant.webhook_secret not in worker_log_text
        assert "full@imperion-e2e.example" not in worker_log_text
    finally:
        for p in (beat_proc, worker_proc):
            p.terminate()
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
        test_celery.close()
        worker_log.close()
        beat_log.close()
