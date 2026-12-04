# Imperion Data Systems — Backend Engineering Intern Technical Assessment

**Duration:** 72 Hours from Receipt

**Submission Format:** Private GitHub Repository (preserving full `.git` history)

**Primary Stack:** Python 3.11+, FastAPI, PostgreSQL 15+ (Async SQLAlchemy 2.0 + Alembic), Redis, Celery, Docker Compose

---

## 1. Context & Problem Statement

At **Imperion Data Systems**, we build multi-tenant AI automation and revenue infrastructure where external events (leads, messages, CRM updates) arrive in unpredictable bursts across isolated client organizations. In production, external webhooks retry aggressively, LLM APIs rate-limit or return malformed JSON, and downstream client CRMs experience transient outages.

Your task is to design and build a **Multi-Tenant Event Ingestion, AI Lead Qualification & Dual-Write CRM Sync Engine**. The system must ingest incoming lead webhooks with low edge latency, qualify and score them asynchronously using an LLM, enforce strict tenant data isolation at the database level, and reliably synchronize qualified leads to a downstream CRM service without split-brain data drift.

---

## 2. Core Functional & Architectural Requirements

### A. Low-Latency, Authenticated Webhook Edge
* **Endpoint:** `POST /v1/webhooks/{tenant_slug}/leads`
* **Signature Verification:** Validate the `X-Imperion-Signature` header using HMAC-SHA256 over the raw request payload against the tenant's secret key using constant-time comparison. Reject missing or invalid signatures with `401 Unauthorized`.
* **Idempotency Under Concurrency:** Clients frequently fire duplicate webhooks concurrently. Enforce strict idempotency using `X-Idempotency-Key` (and composite uniqueness on `(tenant_id, external_lead_id)`). If 50 identical requests arrive within 200ms, the system must create **only one** lead record and enqueue **only one** qualification job, returning a clean `200 OK` or `202 Accepted` on duplicates without raising unhandled integrity errors.
* **Non-Blocking Edge:** The endpoint must persist the raw event and enqueue background processing quickly (targeting `< 50ms` local response time). Never block the HTTP worker on LLM or downstream CRM network calls.

### B. Strict Multi-Tenant Data Isolation (Database + Application Layer)
* **Schema & Migrations:** Model `tenants`, `leads`, `qualification_results`, and `outbox_events` (or `delivery_attempts`) using **Async SQLAlchemy 2.0** and **Alembic** migrations. Do not use `Base.metadata.create_all()` in application startup.
* **PostgreSQL Row-Level Security (RLS):** Enforce tenant isolation directly in PostgreSQL using RLS policies driven by transaction-scoped session variables (`SET LOCAL app.current_tenant_id = ...`), paired with mandatory tenant-scoped FastAPI dependencies and explicit tenant context propagation into Celery workers.
* **Tenant-Scoped Read & Replay Endpoints:**
  * `GET /v1/leads` (cursor- or offset-paginated, filterable by `status` and `tier`)
  * `GET /v1/leads/{lead_id}`
  * `POST /v1/leads/{lead_id}/replay` (re-triggers downstream CRM dispatch for failed deliveries)
  * Requests authenticated for Tenant A must never read, mutate, or infer the existence of Tenant B's records (return `404 Not Found` on cross-tenant ID lookups).

### C. Resilient Async AI Qualification Pipeline (Celery + Redis)
* **Queue Semantics:** Configure Celery workers with `acks_late=True`, explicit soft/hard time limits, and safe task serialization.
* **Structured LLM Qualification:** Enrich each incoming lead (name, company, email, message, source metadata) via an LLM call that outputs a strictly validated Pydantic structure:
  * `score` (`int`, `0–100`)
  * `tier` (`HOT` | `WARM` | `COLD`)
  * `intent_category` (`str`)
  * `reasoning` (`str`, max 250 chars)
  * *(Note: Support both a real LLM API key via environment variables and the included local mock LLM endpoint in `docker-compose.yml` so the entire suite runs deterministically offline.)*
* **Fault Tolerance & Dead-Letter Routing:**
  * Transient upstream failures (`429 Too Many Requests`, `502/503/504`, network timeouts) must trigger exponential backoff with jitter.
  * Malformed LLM JSON or schema validation failures must trigger a bounded self-correction retry (max 2 attempts) before routing permanently poisoned payloads to a Dead-Letter Queue (DLQ) / `FAILED_PERMANENT` status with full error diagnostics.

### D. Dual-Write Durability & Compensating State Machine
* Once a lead is scored, the qualification result must be committed in PostgreSQL **and** delivered via HTTP `POST` to the tenant's downstream CRM webhook URL (provided via a mock CRM container in `docker-compose.yml` that intentionally injects random `503` errors and latency spikes).
* **Preventing Split-Brain Drift:** Implement a **Transactional Outbox** pattern or explicit compensating state machine (`INGESTED` -> `SCORED` -> `DISPATCH_PENDING` -> `DISPATCHED` / `DISPATCH_FAILED`) so that:
  1. A crash or `503` storm from the mock CRM never causes a scored lead to be silently dropped.
  2. Retries include a deterministic delivery idempotency header (`X-Delivery-ID`) so the downstream CRM never receives duplicate lead creations.
  3. Include a periodic Celery Beat reconciliation sweep that detects and recovers leads stuck in `DISPATCH_PENDING` beyond a configurable SLA threshold.

### E. Auditing & Refactoring Legacy Starter Code
* The starter repository includes `app/services/legacy_processor.py`, which handles baseline webhook parsing, tenant lookup, and synchronous downstream forwarding.
* **Do not delete this file and rewrite from scratch.** You must audit `legacy_processor.py`, fix its concurrency, security, and async-safety defects, and integrate it cleanly into your architecture. Document every defect you uncovered and how you resolved it inside `ARCHITECTURE.md`.

### F. Observability & Integration Testing
* **Structured JSON Logging:** Emit structured JSON logs across FastAPI and Celery containing `timestamp`, `level`, `correlation_id`, `tenant_id`, `lead_id`, and `event`. Propagate `correlation_id` from the incoming webhook header (or generate one) through Celery task headers to the outbound CRM request.
* **Deep Health Check:** `GET /health/ready` must actively verify PostgreSQL connectivity, Redis connectivity, and at least one responsive Celery worker.
* **Adversarial Integration Suite (`pytest`):** Write automated integration tests executing against live PostgreSQL, Redis, and mock services inside Docker (do not mock the database or Redis):
  1. **Concurrency Burst Test:** Fire 30 parallel identical webhooks (`asyncio.gather`) and verify exactly 1 database lead row, 1 LLM call, and 1 CRM dispatch occur.
  2. **Cross-Tenant Isolation Test:** Ingest leads under Tenant A and Tenant B, then verify Tenant A cannot list, fetch, or replay Tenant B's leads—and verify RLS blocks raw session queries lacking tenant context.
  3. **Chaos & Dual-Write Recovery Test:** Simulate LLM malformed JSON responses and downstream CRM `503` bursts, verifying backoff retries, DLQ routing, and eventual consistency via the outbox/reconciliation worker.

---

## 3. Mandatory AI-Assisted Engineering Protocol (`AI_WORKFLOW.md`)

Using AI coding assistants (Claude, ChatGPT, Cursor, Antigravity, Copilot) is **encouraged**—we expect strong engineers to use modern AI tooling effectively. However, how you architect before prompting, constrain generated code, and catch subtle AI blind spots is a core part of this evaluation.

You must include **`AI_WORKFLOW.md`** in the root of your repository covering:
1. **Architecture Before Prompting:** Outline the core schema, state transitions, and locking strategy you designed *before* asking an AI to write implementation code.
2. **Prompt & Session Logs:** Include exported Markdown transcripts (or shareable links) of the key AI sessions used during design, implementation, and debugging.
3. **AI Critique & Defect Catch Log:** Document **at least 3 specific instances** where an AI assistant produced flawed, insecure, or suboptimal code (e.g., blocking calls inside `async def`, SQLAlchemy session lifecycle bugs, incomplete tenant scoping, or race-prone idempotency checks) and explain how you identified and corrected each issue.

---

## 4. Deliverables & Verification Checklist

Your repository must contain:
* `README.md` — Exact commands to boot the stack, run migrations, execute tests, and trigger a sample webhook.
* `ARCHITECTURE.md` — System diagram (ASCII/Mermaid), database schema & RLS design, dual-write failure handling, and the `legacy_processor.py` bug audit report.
* `AI_WORKFLOW.md` — Your AI workflow breakdown, prompt transcripts, and critique log.
* `.env.example` — All required configuration keys with safe local defaults.

### Submission Rules
* **Git History Integrity:** Submit a repository with incremental, meaningful commits showing your engineering progression. Single-commit code dumps or repositories with stripped `.git` history will not be reviewed.
* **Zero-Touch Boot:** Reviewers will evaluate your submission by running:
  ```bash
  cp .env.example .env
  docker compose up --build -d
  docker compose exec api pytest -v
  ```
  Everything must build, migrate, boot, and pass tests cleanly without manual database intervention.


---

## 5. Implemented Local Setup, Migrations, Tests & Sample Webhook Runbook

### Implemented Components
- **Database & RLS ([app/models.py](file:///home/pratik/imperion-backend-assessment-starter/app/models.py), [app/database.py](file:///home/pratik/imperion-backend-assessment-starter/app/database.py), [alembic/versions/](file:///home/pratik/imperion-backend-assessment-starter/alembic/versions)):** PostgreSQL 15+ async SQLAlchemy 2.0 (`asyncpg`), separated `MIGRATION_DATABASE_URL` (`imperion`) and runtime `DATABASE_URL` (`app_user`, `NOSUPERUSER NOBYPASSRLS`), forced Row-Level Security (`app.current_tenant_id` via `SET LOCAL`), and composite `(lead_id, tenant_id)` foreign keys.
- **Webhook Edge ([app/api/v1/webhooks.py](file:///home/pratik/imperion-backend-assessment-starter/app/api/v1/webhooks.py), [app/services/webhook_ingestion.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/webhook_ingestion.py)):** `POST /v1/webhooks/{tenant_slug}/leads` with raw-body `HMAC-SHA256` verification (`X-Imperion-Signature`, `hmac.compare_digest`), header length bounds (`X-Idempotency-Key <= 255`, `X-Correlation-ID <= 128`), and atomic `INSERT ... ON CONFLICT DO NOTHING` deduplication + transactional `LEAD_QUALIFICATION_REQUESTED` outbox creation.
- **Relay, Worker & Beat ([app/services/outbox_relay.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/outbox_relay.py), [app/workers/celery_app.py](file:///home/pratik/imperion-backend-assessment-starter/app/workers/celery_app.py), [app/workers/tasks.py](file:///home/pratik/imperion-backend-assessment-starter/app/workers/tasks.py)):** Per-tenant Beat relay (`reconcile_outbox`, every `5.0s`) claims `DISPATCH_PENDING` / stale `ENQUEUED` (`30s` SLA) rows via `FOR UPDATE SKIP LOCKED` with `90s` lease fencing (`locked_by`), dispatching `qualify_lead` and `dispatch_crm_delivery` (`acks_late=True`).
- **LLM Qualification ([app/services/llm_client.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/llm_client.py), [app/services/qualification.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/qualification.py), [app/schemas/qualification.py](file:///home/pratik/imperion-backend-assessment-starter/app/schemas/qualification.py)):** Deterministic mock LLM + OpenAI support, strict Pydantic v2 validation, exponential backoff with jitter, bounded max 2 self-correction retries, and PostgreSQL `FAILED_PERMANENT` (`failure_diagnostics`, `failed_at`) + Redis DLQ (`dlq:qualification`).
- **CRM Delivery & Replay ([app/services/crm_dispatcher.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/crm_dispatcher.py)):** Two-transaction `FOR UPDATE SKIP LOCKED` outbox delivery (`httpx.AsyncClient` outside DB TX), deterministic `X-Delivery-ID` and `X-Correlation-ID`, `503`/timeout retry backoff, `409` conflict verification, and `dlq:crm_delivery`.
- **Tenant APIs & Readiness ([app/api/v1/leads.py](file:///home/pratik/imperion-backend-assessment-starter/app/api/v1/leads.py), [app/api/v1/health.py](file:///home/pratik/imperion-backend-assessment-starter/app/api/v1/health.py), [app/services/readiness.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/readiness.py)):** HMAC-authenticated `GET /v1/leads`, `GET /v1/leads/{lead_id}`, `POST /v1/leads/{lead_id}/replay` (`404` cross-tenant), and deep `GET /health/ready` (PostgreSQL, Redis, Celery worker).
- **Legacy Refactor ([app/services/legacy_processor.py](file:///home/pratik/imperion-backend-assessment-starter/app/services/legacy_processor.py)):** Refactored `process_legacy_lead_forward(...)` fixing cross-tenant lookup, check-then-insert race, blocking `requests.post`, `MissingGreenlet`, missing `X-Delivery-ID`, and silent CRM failure reporting.
- **Structured Logging ([app/core/logging.py](file:///home/pratik/imperion-backend-assessment-starter/app/core/logging.py)):** `contextvars`-backed JSON logs (`timestamp`, `level`, `correlation_id`, `tenant_id`, `lead_id`, `event`) with secret/PII field filtering across FastAPI and Celery.

### Prerequisites & Clean Compose Startup Commands
1. **Prerequisites:** Docker Engine + Docker Compose v2 (for Compose boot), or local Python 3.11+ virtual environment with PostgreSQL 15+, Redis 7+, and `mock_services`.
2. **Environment & Clean Compose Stack:**
   ```bash
   cp .env.example .env
   docker compose up --build -d
   ```
   The one-shot `migrate` service runs `alembic upgrade head` using `MIGRATION_DATABASE_URL` before `api`, `celery_worker`, and `celery_beat` start.

### Manual Migration & Schema Verification Commands
```bash
MIGRATION_DATABASE_URL="postgresql+asyncpg://imperion:imperion_secret@127.0.0.1:5433/imperion_leads" \
  .venv/bin/alembic upgrade head

MIGRATION_DATABASE_URL="postgresql+asyncpg://imperion:imperion_secret@127.0.0.1:5433/imperion_leads" \
  .venv/bin/alembic current

MIGRATION_DATABASE_URL="postgresql+asyncpg://imperion:imperion_secret@127.0.0.1:5433/imperion_leads" \
  .venv/bin/alembic check
# Expected: "6ac3ddc7cd60 (head)" and "No new upgrade operations detected."
```

### Seed a Local Demo Tenant (PostgreSQL Owner Role)
```bash
MIGRATION_DATABASE_URL="postgresql+asyncpg://imperion:imperion_secret@127.0.0.1:5433/imperion_leads" \
.venv/bin/python - <<'PY'
import asyncio, os, uuid
from app.database import build_engine, build_sessionmaker
from app.models import Tenant

async def seed():
    eng = build_engine(os.environ["MIGRATION_DATABASE_URL"])
    fac = build_sessionmaker(eng)
    async with fac() as s:
        async with s.begin():
            s.add(Tenant(
                id=uuid.uuid4(),
                slug="acme-demo",
                name="Acme Demo",
                webhook_secret="demo_local_webhook_secret",
                # Use http://mock_services:8001/mock-crm/leads (or None) when running inside Docker Compose
                crm_webhook_url="http://127.0.0.1:8001/mock-crm/leads",
            ))
    await eng.dispose()

asyncio.run(seed())
PY
```

### Trigger a Signed Sample Webhook & Expected Responses
```bash
BODY='{"external_lead_id":"lead-demo-100","name":"Ada Lovelace","company":"Analytical Engines","email":"ada@example.com","message":"Requesting enterprise demo","source_metadata":{"source":"docs"}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "demo_local_webhook_secret" | awk '{print $2}')

curl -i -X POST "http://127.0.0.1:8000/v1/webhooks/acme-demo/leads" \
  -H "Content-Type: application/json" \
  -H "X-Imperion-Signature: sha256=${SIG}" \
  -H "X-Idempotency-Key: idem-demo-100" \
  -H "X-Correlation-ID: corr-demo-100" \
  -d "$BODY"
```
- **First delivery (new lead):** `HTTP/1.1 202 Accepted` with `{"lead_id":"<uuid>","external_lead_id":"lead-demo-100","status":"INGESTED","duplicate":false,"enqueue_intent_created":true,"correlation_id":"corr-demo-100"}`.
- **Identical retry:** `HTTP/1.1 200 OK` with `"duplicate":true,"enqueue_intent_created":false`.
- **Reused `X-Idempotency-Key` with changed payload:** `HTTP/1.1 409 Conflict`.
- **Invalid/missing signature or unknown tenant:** `HTTP/1.1 401 Unauthorized` (`{"detail":"Invalid or missing webhook signature"}`).

### Host Test Execution Command
```bash
NO_PROXY="127.0.0.1,localhost" no_proxy="127.0.0.1,localhost" \
MIGRATION_DATABASE_URL="postgresql+asyncpg://imperion:imperion_secret@127.0.0.1:5433/imperion_leads" \
DATABASE_URL="postgresql+asyncpg://app_user:app_user_local_secret@127.0.0.1:5433/imperion_leads" \
REDIS_URL="redis://127.0.0.1:6379/0" \
CELERY_BROKER_URL="redis://127.0.0.1:6379/0" \
CELERY_RESULT_BACKEND="redis://127.0.0.1:6379/1" \
MOCK_LLM_URL="http://127.0.0.1:8001/mock-llm/qualify" \
MOCK_CRM_URL="http://127.0.0.1:8001/mock-crm/leads" \
  .venv/bin/pytest -v
```
*(Compose note: `docker compose up --build -d` was not executed directly on this host because standalone `imperion-postgres`, `imperion-redis`, and `imperion-mock-services` containers already bind ports `5433`, `6379`, and `8001` and `.env` is kept uncommitted.)*
