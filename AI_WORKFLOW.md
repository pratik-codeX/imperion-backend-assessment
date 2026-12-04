# AI-Assisted Engineering Workflow & Architecture Log

> **Status Notice:**
> This file documents the pre-implementation architecture (designed before writing application code), chronological engineering sessions, and genuine AI defects caught and resolved across implementation and independent audit.
>
> **Session Transcript Availability:** All AI sessions ran locally inside Antigravity IDE. External shareable transcript URLs do not exist for these local IDE sessions, and raw internal harness transcripts are not included to keep secrets/noise out of the document; no synthetic transcripts or fabricated links have been added.

---

## 1. Assessment Requirements Summary

Based on the assessment specification in [README.md](file:///home/pratik/imperion-backend-assessment-starter/README.md) and the starter codebase:

- **A. Authenticated, Non-Blocking Webhook Edge:** `POST /v1/webhooks/{tenant_slug}/leads` with raw-body HMAC-SHA256 verification (`X-Imperion-Signature`, constant-time compare, `401` on invalid/missing), concurrency-safe idempotency (`X-Idempotency-Key` + `(tenant_id, external_lead_id)` unique constraint, clean `200`/`202` on duplicates, 50 concurrent bursts -> 1 lead + 1 job), and `< 50ms` local response time.
- **B. Multi-Tenant Isolation:** Async SQLAlchemy 2.0 + Alembic migrations (no `Base.metadata.create_all()`), PostgreSQL RLS via `SET LOCAL app.current_tenant_id = ...` with a non-superuser/non-`BYPASSRLS` app role, tenant-scoped FastAPI dependencies, explicit tenant context propagation into Celery, and tenant-scoped endpoints (`GET /v1/leads`, `GET /v1/leads/{lead_id}`, `POST /v1/leads/{lead_id}/replay` returning `404` on cross-tenant lookups).
- **C. Resilient AI Qualification Pipeline:** Celery + Redis (`acks_late=True`, soft/hard time limits, JSON serialization, small ID payloads, idempotent execution), strict Pydantic output (`score` 0–100, `tier` `HOT|WARM|COLD`, `intent_category`, `reasoning` <= 250 chars), `OPENAI_API_KEY` + offline deterministic `mock_services` support, exponential backoff with jitter on `429/502/503/504`/timeouts, max 2 bounded self-correction retries on malformed JSON/schema errors, and `FAILED_PERMANENT` + DLQ with diagnostics.
- **D. Dual-Write Durability & Outbox Recovery:** Transactional Outbox (`INGESTED` -> `SCORED` -> `DISPATCH_PENDING` -> `DISPATCHED` / `DISPATCH_FAILED`), deterministic `X-Delivery-ID` reused on retries against `mock_crm_leads`, concurrency-safe claiming (`FOR UPDATE SKIP LOCKED`), Celery Beat stale-work reconciliation sweep, and operator replay.
- **E. Legacy Code Audit & Refactoring:** Preserve and refactor `app/services/legacy_processor.py` (do not delete), fixing tenant scoping, race conditions, blocking `requests.post`, async lazy-load `MissingGreenlet`, silent CRM failures, and missing `X-Delivery-ID`.
- **F. Observability & Integration Testing:** Structured JSON logs (`timestamp`, `level`, `correlation_id`, `tenant_id`, `lead_id`, `event`), `correlation_id` propagation to Celery and CRM, deep `GET /health/ready` (PostgreSQL + Redis + Celery worker), and Docker-backed `pytest` adversarial integration tests (without mocking PostgreSQL or Redis).

---

## 2. Pre-Prompt Architecture Decisions

These design decisions were finalized **before** generating any application implementation code:

1. **Database Schema & Ownership Relationships:**
   - Existing models in `app/models.py`: `Tenant`, `Lead`, `LeadNote`.
   - Planned additions via Alembic: unique `(tenant_id, external_lead_id)` and partial unique `(tenant_id, idempotency_key)` constraints plus `payload_hash`, `failure_diagnostics` (`JSONB`), and `failed_at` on `leads`; `tenant_id` (`NOT NULL`) on `lead_notes`; new `qualification_results` and `outbox_events` tables, each carrying an explicit `NOT NULL` `tenant_id` foreign key so RLS applies uniformly to every tenant-owned table.
2. **Lead & Delivery State Transitions:**
   - Lead states: `INGESTED` -> `SCORED` -> `DISPATCH_PENDING` -> `DISPATCHED` (or `DISPATCH_FAILED`, and `FAILED_PERMANENT` with durable `failure_diagnostics` in PostgreSQL if qualification fails permanently).
   - Outbox states: `DISPATCH_PENDING` -> `DISPATCHED` or `DISPATCH_FAILED` (recoverable via `POST /v1/leads/{lead_id}/replay`).
3. **Idempotency & Locking Strategy:**
   - Webhook edge uses PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` backed by `UNIQUE (tenant_id, external_lead_id)` and `UNIQUE (tenant_id, idempotency_key)` instead of race-prone check-then-insert `SELECT` logic. Reusing `X-Idempotency-Key` with a different `payload_hash` or `external_lead_id` returns `409 Conflict`.
   - Outbox workers use a **two-transaction claim pattern**: TX1 claims via `FOR UPDATE SKIP LOCKED`, sets `locked_at` / `locked_by` (lease `60s` > CRM timeout `10s`), and commits; HTTP runs outside any DB TX; TX2 records the outcome (`2xx`, `503`/timeout retry, or `409` same-delivery-ID check) and clears the lock.
4. **Transaction Boundaries & Tenant-Context Propagation:**
   - `MIGRATION_DATABASE_URL` (`imperion` owner) is strictly separated from runtime `DATABASE_URL` (`app_user` with `NOSUPERUSER NOBYPASSRLS`).
   - Every tenant-scoped DB transaction executes `SET LOCAL app.current_tenant_id = :tid`, automatically cleared on commit/rollback when the `asyncpg` connection returns to the pool.
   - Tenant-scoped read/replay endpoints authenticate requests via HMAC (`X-Imperion-Tenant`, `X-Imperion-Timestamp`, `X-Imperion-Signature`) rather than trusting unsigned tenant headers.
   - Celery tasks receive explicit `(lead_id, tenant_id, correlation_id)` / `(outbox_id, tenant_id, correlation_id)` arguments with `acks_late=True`, `task_reject_on_worker_lost=True`, and `visibility_timeout=300` (> `task_time_limit=60`).
5. **Outbox, Retry & Reconciliation Strategy:**
   - Qualification commits `qualification_results` and `outbox_events` atomically in one transaction.
   - `X-Delivery-ID` is deterministically derived per logical lead delivery so retries against `mock_crm_leads` (`503` x2 -> `200` on attempt 3) are idempotent.
   - Celery Beat iterates per tenant (`SET LOCAL app.current_tenant_id`) to recover both stale `DISPATCH_PENDING` outbox rows (past SLA / expired lock lease) and stale `INGESTED` leads (API crash before Redis enqueue).
6. **Security Boundaries & Failure Assumptions:**
   - Raw request bytes verified with `hmac.compare_digest`; secrets (`webhook_secret`, `OPENAI_API_KEY`, DB credentials) never logged or committed.
   - Cross-tenant API lookups always return `404 Not Found`; unauthenticated/invalid signatures return `401 Unauthorized`.
   - Assume LLM HTTP `200` can still contain truncated/invalid JSON and downstream CRM calls can fail (`503`) or crash mid-flight; PostgreSQL `leads.failure_diagnostics` + `failed_at` (not Redis alone) durably records permanent failures.

---

## 3. Planned Implementation Stages

Ordered by risk, dependencies, and the assessment evaluation rubric:

1. **Stage 1 — Local Tooling & Zero-Touch Environment Readiness:** Ensure Docker Compose v2 is available, sufficient disk space exists, `.env` is configured from `.env.example`, and local port `5432` conflicts are resolved.
2. **Stage 2 — Database Foundation, Models, Alembic & PostgreSQL RLS:** Implement async SQLAlchemy engine/session (`app/db/`), complete ORM models (`QualificationResult`, `OutboxEvent`, constraints), Alembic migrations, non-superuser `app_user` role, and RLS policies (`SET LOCAL app.current_tenant_id`).
3. **Stage 3 — Authenticated Webhook Edge & Legacy Refactor:** Implement raw-body HMAC verification, concurrency-safe `INSERT ... ON CONFLICT` idempotency, `POST /v1/webhooks/{tenant_slug}/leads`, and refactor `app/services/legacy_processor.py` into async-safe, tenant-isolated helpers.
4. **Stage 4 — Tenant-Scoped Read/Replay APIs & Observability:** Implement `GET /v1/leads`, `GET /v1/leads/{lead_id}`, `POST /v1/leads/{lead_id}/replay`, structured JSON logging with `correlation_id`, and deep `GET /health/ready`.
5. **Stage 5 — Celery, Redis, AI Qualification & Transactional Outbox:** Wire Celery worker + Beat in `docker-compose.yml` and `app/workers/`, implement LLM adapter + Pydantic validation + bounded self-correction/DLQ, outbox dispatcher with deterministic `X-Delivery-ID` and `FOR UPDATE SKIP LOCKED`, and Beat reconciliation sweep.
6. **Stage 6 — Unit & Adversarial Docker Integration Test Suite + Final Docs:** Implement unit tests (`tests/unit/`) and live Docker integration tests (`tests/integration/`), verify zero-touch `cp .env.example .env && docker compose up --build -d && docker compose exec api pytest -v`, and finalize `README.md`, `ARCHITECTURE.md`, and `AI_WORKFLOW.md` with observed command outputs and real defect catches.

---

## 4. AI Tools Used & Their Roles

| Tool | Role in This Project | Human Verification Responsibility |
| :--- | :--- | :--- |
| **Antigravity (AI Coding Assistant)** | Environment inspection, read-only starter code audit, architecture documentation drafting, and mentored incremental implementation/testing (when approved). | Review every architectural decision, inspect every generated diff/migration/query, verify all behavior against live Docker PostgreSQL/Redis/mock services, and catch subtle security, async, or concurrency flaws. |

---

## 5. Session Prompt, Verification & Defect-Catch Log

### Recorded Sessions So Far

| Session / Stage | Prompt Summary | Outcome / Artifacts Produced | Verification Performed |
| :--- | :--- | :--- | :--- |
| **Session 1 — Environment Check** | Inspect local Python, Pip, Git, Docker, Docker Compose, disk space, PostgreSQL, Redis, and curl without installing or modifying anything. | Identified Python 3.12.3, Git 2.43.0, Docker 29.1.3 active, missing `docker compose` CLI plugin, 3.1 GB free on `/`, and local PostgreSQL 16 active on port 5432. | Verified directly via CLI outputs (`python3 --version`, `docker info`, `df -h`, `systemctl is-active docker/postgresql`). |
| **Session 2 — Repository Clone & Audit** | Clone official starter repository with full `.git` history, rename `origin` to `upstream`, and inspect all starter files without modifying code. | Cloned into `/home/pratik/imperion-backend-assessment-starter`, preserved 3-commit history, audited `app/main.py`, `app/models.py`, `app/config.py`, `app/services/legacy_processor.py`, `mock_services/main.py`, and `docker-compose.yml`. | Read all 14 starter files and verified `git status`, `git log`, and `git remote -v`. |
| **Session 3 — Pre-Code Architecture Design** | Design complete target architecture and AI workflow plan before writing application code. | Created `ARCHITECTURE.md` and `AI_WORKFLOW.md` clearly separating existing starter code from planned implementation. | Verified no Python, Docker, migration, or test files were created or modified. |
| **Session 4 — Architecture Review Gap Closure** | Review `ARCHITECTURE.md` and `AI_WORKFLOW.md` against assessment requirements and close all 6 `PARTIAL` findings without modifying code. | Updated `ARCHITECTURE.md` and `AI_WORKFLOW.md` with `X-Idempotency-Key` `409` policy, stale `INGESTED` sweep, Redis `visibility_timeout` & outbox lease TTL, HMAC auth for `/v1/leads*`, per-tenant Beat iteration, `MIGRATION_DATABASE_URL` separation, two-TX outbox claim pattern, durable `failure_diagnostics`/`failed_at` in PostgreSQL, legacy signature/`LeadNote` RLS, and expanded integration test plan. | Verified `git status` shows only `ARCHITECTURE.md` and `AI_WORKFLOW.md` modified/untracked. |
| **Session 5 — Stage 1 Database Foundation** | Implement async SQLAlchemy 2.0 database layer, complete ORM models, Alembic async migrations, least-privilege `app_user` role, PostgreSQL RLS policies, port `5433:5432` Docker compatibility, and real-PostgreSQL tests. | Updated `.env.example`, `app/config.py`, `docker-compose.yml`, and `app/models.py`; created `app/database.py`, `alembic.ini`, `alembic/env.py`, initial migration `9b7c85a45703`, `pytest.ini`, `tests/unit/test_models_metadata.py`, and `tests/integration/test_database_rls.py`. | Ran `alembic upgrade head`, `alembic downgrade base`, `alembic upgrade head`, `alembic check`, and `pytest -v` (10 passed, 0 failed, 0 skipped) against live `postgres:15-alpine` on port `5433`. |
| **Session 6 — Stage 1.1 Composite FKs & Stage 2 Webhook Edge** | Fix cross-tenant child FK integrity (`6e701a49dd0b`) and implement authenticated, concurrency-safe webhook ingestion (`POST /v1/webhooks/{tenant_slug}/leads`) with durable qualification enqueue intent. | Updated `app/models.py`, `app/main.py`, `tests/integration/test_database_rls.py`; created migration `6e701a49dd0b`, `app/core/security.py`, `app/schemas/webhook.py`, `app/services/webhook_ingestion.py`, `app/api/v1/webhooks.py`, `tests/unit/test_webhook_security.py`, and `tests/integration/test_webhook_ingestion.py`. | Ran `alembic upgrade head`, `alembic check`, and `pytest -v` (19 passed, 0 failed, 0 skipped) against live `postgres:15-alpine` on port `5433`, including a 30-request concurrent burst test. |

---

### AI Critique & Defect-Catch Log

- **Instance #1 — Cross-Tenant Foreign Key Attachment Despite RLS**
  - **Stage / File:** Stage 1 -> Stage 1.1 (`app/models.py`, `alembic/versions/9b7c85a45703_initial_schema_roles_and_rls.py`)
  - **What Was Initially Produced:** `LeadNote`, `QualificationResult`, and `OutboxEvent` used single-column `ForeignKey("leads.id")` alongside `tenant_id` RLS policies.
  - **Why It Was Wrong / Unsafe:** PostgreSQL FK checks bypass RLS internally, so under Tenant A's valid `SET LOCAL app.current_tenant_id`, a child row with `tenant_id = tenant_a_id` and `lead_id = lead_b_id` passed both RLS `WITH CHECK` and the FK check, allowing cross-tenant record attachment.
  - **How It Was Identified:** Database integrity & security review before Stage 2.
  - **Code Change Applied:** Added `UniqueConstraint("id", "tenant_id", name="uq_leads_id_tenant_id")` on `Lead` and replaced the child single-column FKs with composite `ForeignKeyConstraint(["lead_id", "tenant_id"], ["leads.id", "leads.tenant_id"], ondelete="CASCADE")` in migration `6e701a49dd0b`.
  - **Test / Review Proving the Fix:** `test_composite_fk_prevents_cross_tenant_child_references` in `tests/integration/test_database_rls.py` proves PostgreSQL rejects cross-tenant child `INSERT` and `UPDATE` with `IntegrityError` (`sqlstate == "23503"`).

- **Instance #2 — Alembic Autogenerate Constraint Ordering Defect**
  - **Stage / File:** Stage 1.1 (`alembic/versions/6e701a49dd0b_enforce_composite_tenant_lead_foreign_.py`)
  - **What Was Initially Produced:** `alembic revision --autogenerate` emitted `op.create_foreign_key('fk_lead_notes_lead_tenant', ...)` *before* `op.create_unique_constraint('uq_leads_id_tenant_id', ...)` in `upgrade()`, and dropped `uq_leads_id_tenant_id` *before* dropping `fk_lead_notes_lead_tenant` in `downgrade()`.
  - **Why It Was Wrong / Unsafe:** Running the raw autogenerated migration would fail in PostgreSQL because the target unique constraint does not exist yet on `upgrade` and still has dependent FKs on `downgrade`.
  - **How It Was Identified:** Manual line-by-line review of the autogenerated migration script before running `alembic upgrade`.
  - **Code Change Applied:** Reordered `upgrade()` to run preflight cross-tenant/orphan checks, create `uq_leads_id_tenant_id` first, then replace the three FKs; reordered `downgrade()` to drop all composite FKs before dropping `uq_leads_id_tenant_id`.
  - **Test / Review Proving the Fix:** `alembic upgrade head`, disposable DB `upgrade -> downgrade -> upgrade`, and `alembic check` all succeeded cleanly.


---

## 6. Completed Stage Log & Additional Defect Catches (Stages 3.1 – 3.9)

| Stage | Scope Implemented | Commit | Verification |
| :--- | :--- | :--- | :--- |
| **Stage 3.1** | Celery + Redis foundation (`app/workers/celery_app.py`, `ping` task, Compose `celery_worker`, settings validation) | `d0f633b` | `pytest -v` (27 passed in 4.15s) |
| **Stage 3.2** | LLM qualification pipeline, Pydantic output schema, `NullPool` worker sessionmaker, bounded 2 self-correction retries, `FAILED_PERMANENT` + Redis DLQ | `1281fb4` | `pytest -v` (37 passed in 7.57s) |
| **Stage 3.3** | Transactional outbox relay (`FOR UPDATE SKIP LOCKED`, `locked_by` fencing, Beat `reconcile_outbox`, migration `6ac3ddc7cd60`, Compose `celery_beat`) | `f345990` | `alembic check`; `pytest -v` (40 passed in 12.65s) |
| **Stage 3.4** | Two-transaction CRM dispatcher, deterministic `X-Delivery-ID`, `503`/timeout backoff, `409` duplicate vs unrelated conflict handling, `dlq:crm_delivery` | `ce514fe` | `pytest -v` (44 passed in 11.60s) |
| **Stage 3.5** | HMAC-authenticated tenant APIs (`GET /v1/leads`, `GET /v1/leads/{id}`, `POST /v1/leads/{id}/replay`, `404` cross-tenant hiding) | `8be154f` | `pytest -v` (47 passed in 17.96s) |
| **Stage 3.6** | Deep dependency readiness probe (`GET /health/ready` for PostgreSQL, Redis, active Celery worker) | `5bb760f` | `pytest -v` (49 passed in 21.39s) |
| **Stage 3.7** | Audit & refactor of `app/services/legacy_processor.py` (tenant RLS, atomic `ON CONFLICT`, `selectinload`, `httpx.AsyncClient`, `X-Delivery-ID`, outbox durability) | `cc7ff63` | `pytest -v` (51 passed in 20.90s) |
| **Stage 3.8** | Shared `contextvars` structured JSON logging + secret redaction across FastAPI & Celery + full E2E pipeline test | `55a7fcc` | `pytest -v` (53 passed in 24.99s) |
| **Stage 3.9** | Added one-shot `migrate` service to `docker-compose.yml`; verified `docker build -t imperion-api .`, `alembic check`, webhook HTTP latency | `caded89` | `pytest -v` (53 passed in 26.25s); webhook latency `6.02–7.65ms` |
| **Final Gap Closure & Docs** | Fixed `LLMClient._build_openai_payload` model settings reference, added 50x concurrency test, hardened Celery/E2E subprocess tests, removed stale TODO, finalized docs | Local `main` | `pytest -v` (55 passed in 25.52s); Celery x3 & E2E x3 passed; `alembic check` clean |

### Additional Real Defects Caught During Implementation
- **Instance #3 — Upstream `fastapi 0.165.1` + `opentelemetry-api 1.46.0` Startup Crash:**
  - **Where:** `mock_services/requirements.txt` and `requirements.txt`.
  - **Issue:** Unpinned dependency installs pulled `opentelemetry-api 1.46.0`, causing `TypeError: get_logger() takes 1 positional argument` during `mock_services` container startup.
  - **Fix & Proof:** Pinned `opentelemetry-api>=1.44.0,<1.46.0` (`1.45.3` resolved); verified live `imperion-mock-services` container health and `docker build -t imperion-api .` succeeded.
- **Instance #4 — Celery AsyncIO Loop Reuse Error with Pooled `asyncpg` Connections:**
  - **Where:** `app/database.py` & Celery tasks running `asyncio.run(...)`.
  - **Issue:** Reusing a standard `AsyncEngine` connection pool across sequential `asyncio.run(...)` calls inside preforked Celery tasks risks binding `asyncpg` futures to a closed event loop.
  - **Fix & Proof:** Added `worker_session_factory()` backed by `NullPool` for per-task event loops; verified in live worker subprocess integration tests (`test_qualification_pipeline.py`, `test_end_to_end_pipeline.py`).
- **Instance #5 — Legacy Processor Async & Isolation Defects:**
  - **Where:** `app/services/legacy_processor.py`.
  - **Issue:** Missing `tenant_id` filter/RLS setup, check-then-insert race, synchronous `requests.post` blocking event loop, post-commit lazy-load `MissingGreenlet` on `lead.notes`, missing `X-Delivery-ID`, and `forwarded=True` returned on swallowed failures.
  - **Fix & Proof:** Refactored `process_legacy_lead_forward(...)` with `SET LOCAL`, atomic `ON CONFLICT`, `selectinload`, `httpx.AsyncClient`, deterministic `X-Delivery-ID`, and `CRM_DELIVERY` outbox persistence; verified in `tests/integration/test_legacy_processor.py`.
- **Instance #6 — Module-Global Settings Bypass & Subprocess Buffering/Timeout Sensitivity (Final Audit Catch):**
  - **Where:** `app/services/llm_client.py` (`_build_openai_payload`), `tests/integration/test_celery_worker.py`, and `tests/integration/test_end_to_end_pipeline.py`.
  - **Issue:** `_build_openai_payload` was a `@staticmethod` reading global `settings.OPENAI_MODEL` instead of `self.settings.OPENAI_MODEL`, ignoring custom `Settings` passed to `LLMClient(custom_settings)`; meanwhile, Celery subprocess integration tests did not set `PYTHONUNBUFFERED=1` or include worker logs on timeout and used tight `15s`/`30s` windows that timed out under heavy host swap pressure.
  - **Fix & Proof:** Converted `_build_openai_payload` to an instance method using `self.settings.OPENAI_MODEL` (verified by `test_llm_client_uses_injected_settings_openai_model`), and added `PYTHONUNBUFFERED=1`, log-on-failure diagnostics, `--max-interval=2` on test Beat, and swap-tolerant timeouts in `test_celery_worker.py` and `test_end_to_end_pipeline.py`.
