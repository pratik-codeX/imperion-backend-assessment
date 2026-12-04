import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
import redis

from app.config import Settings
from app.workers.celery_app import create_celery_app

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_redis_urls() -> tuple[str, str]:
    loaded = Settings()
    broker = os.environ.get("CELERY_BROKER_URL") or os.environ.get("REDIS_URL") or loaded.effective_celery_broker_url
    backend = os.environ.get("CELERY_RESULT_BACKEND") or os.environ.get("REDIS_URL") or loaded.effective_celery_result_backend
    return broker, backend


def test_live_redis_connectivity() -> None:
    broker_url, _ = _get_redis_urls()
    client = redis.Redis.from_url(broker_url, socket_connect_timeout=2, socket_timeout=2)
    try:
        assert client.ping() is True
    finally:
        client.close()


def test_real_celery_worker_executes_diagnostic_ping_without_db_env(tmp_path: Path) -> None:
    broker_url, backend_url = _get_redis_urls()
    worker_name = f"imperion_test_{uuid.uuid4().hex[:8]}@localhost"
    log_path = tmp_path / "celery_worker.log"

    # Intentionally omit DATABASE_URL and MIGRATION_DATABASE_URL to prove the worker
    # imports cleanly without connecting to PostgreSQL, running migrations, or create_all().
    env = os.environ.copy()
    env.pop("DATABASE_URL", None)
    env.pop("MIGRATION_DATABASE_URL", None)
    env["PYTHONUNBUFFERED"] = "1"
    env["CELERY_BROKER_URL"] = broker_url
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

    test_app = create_celery_app(
        Settings(
            _env_file=None,
            REDIS_URL=broker_url,
            CELERY_BROKER_URL=broker_url,
            CELERY_RESULT_BACKEND=backend_url,
        )
    )

    try:
        ready = False
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log_file.flush()
                output = log_path.read_text(encoding="utf-8")
                pytest.fail(f"Celery worker exited prematurely ({proc.returncode}):\n{output}")
            replies = test_app.control.ping(destination=[worker_name], timeout=1.0)
            if replies:
                ready = True
                break
            time.sleep(0.25)

        if not ready:
            log_file.flush()
            output = log_path.read_text(encoding="utf-8")
            pytest.fail(f"Celery worker did not respond to control.ping within 30s:\n{output}")

        corr_id = f"celery-corr-{uuid.uuid4().hex[:8]}"
        async_result = test_app.send_task(
            "app.workers.tasks.ping",
            kwargs={"correlation_id": corr_id},
        )
        payload = async_result.get(timeout=15)
        assert payload == {
            "status": "pong",
            "task_id": async_result.id,
            "correlation_id": corr_id,
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        test_app.close()
        log_file.close()
