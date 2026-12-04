import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from app.api.v1.health import get_readiness_celery_app, get_readiness_redis_url
from app.config import Settings
from app.database import build_engine, build_sessionmaker, get_session_factory
from app.main import app
from app.workers.celery_app import create_celery_app

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_urls() -> tuple[str, str, str]:
    loaded = Settings()
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    redis_url = os.environ.get("CELERY_BROKER_URL") or os.environ.get("REDIS_URL") or loaded.effective_celery_broker_url
    backend_url = os.environ.get("CELERY_RESULT_BACKEND") or redis_url
    if not runtime_url:
        pytest.fail("DATABASE_URL must be configured")
    return runtime_url, redis_url, backend_url


@pytest_asyncio.fixture
async def ready_env():
    runtime_url, redis_url, backend_url = _get_urls()
    app_engine = build_engine(runtime_url, pool_size=4, max_overflow=0)
    app_factory = build_sessionmaker(app_engine)
    test_celery = create_celery_app(
        Settings(
            _env_file=None,
            REDIS_URL=redis_url,
            CELERY_BROKER_URL=redis_url,
            CELERY_RESULT_BACKEND=backend_url,
        )
    )

    app.dependency_overrides[get_session_factory] = lambda: app_factory
    app.dependency_overrides[get_readiness_redis_url] = lambda: redis_url
    app.dependency_overrides[get_readiness_celery_app] = lambda: test_celery

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client, runtime_url, redis_url, backend_url, test_celery
    finally:
        app.dependency_overrides.clear()
        test_celery.close()
        await app_engine.dispose()


@pytest.mark.asyncio
async def test_health_ready_returns_503_when_no_celery_worker_or_bad_dependency(ready_env) -> None:
    client, runtime_url, redis_url, _, _ = ready_env

    # 1. With no worker running, /health/ready must return 503 (PostgreSQL & Redis ok, celery_worker failing)
    r_no_worker = await client.get("/health/ready")
    assert r_no_worker.status_code == 503
    body = r_no_worker.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["postgres"] == "ok"
    assert body["checks"]["redis"] == "ok"
    assert body["checks"]["celery_worker"] == "no_workers_responding"
    assert body["responsive_workers"] == 0
    # Never leak credentials
    assert "app_user_local_secret" not in r_no_worker.text

    # 2. Bad Redis URL returns 503 for redis without leaking URL/secrets
    app.dependency_overrides[get_readiness_redis_url] = lambda: "redis://127.0.0.1:1/0"
    r_bad_redis = await client.get("/health/ready")
    assert r_bad_redis.status_code == 503
    assert r_bad_redis.json()["checks"]["redis"].startswith("unavailable:")


@pytest.mark.asyncio
async def test_health_ready_returns_200_with_live_postgres_redis_and_celery_worker(
    ready_env, tmp_path: Path
) -> None:
    client, _, redis_url, backend_url, test_celery = ready_env
    worker_name = f"imperion_ready_{uuid.uuid4().hex[:8]}@localhost"
    log_path = tmp_path / "celery_ready_worker.log"

    env = os.environ.copy()
    env.pop("DATABASE_URL", None)
    env.pop("MIGRATION_DATABASE_URL", None)
    env["CELERY_BROKER_URL"] = redis_url
    env["CELERY_RESULT_BACKEND"] = backend_url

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

    try:
        ready = False
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log_file.flush()
                pytest.fail(f"Worker exited:\n{log_path.read_text(encoding='utf-8')}")
            if test_celery.control.ping(destination=[worker_name], timeout=1.0):
                ready = True
                break
            time.sleep(0.5)
        assert ready is True

        resp = await client.get("/health/ready")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ready"
        assert data["checks"] == {
            "postgres": "ok",
            "redis": "ok",
            "celery_worker": "ok",
        }
        assert data["responsive_workers"] >= 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        log_file.close()
