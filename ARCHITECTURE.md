# System Architecture & Design Specification

> **Status Notice (Implemented System Architecture):**
> This document describes the implemented architecture, schema, RLS design, outbox/relay mechanics, failure handling, and legacy processor audit for the completed system.

---

## 1. Overall System Architecture

The Imperion Lead Ingestion, AI Qualification & Dual-Write CRM Sync Engine is a multi-tenant event processing system built on **FastAPI**, **PostgreSQL 15+ (Async SQLAlchemy 2.0 + Alembic)**, **Redis**, and **Celery (Worker + Beat)**.

The core architectural principle is **decoupling the low-latency HTTP ingestion edge from slow, failure-prone AI and CRM network I/O**, while enforcing **database-level tenant isolation (PostgreSQL Row-Level Security)** and **transactional durability (Transactional Outbox)** so no scored lead is silently lost or duplicated.

### Overall Architecture Diagram

```mermaid
flowchart LR
    Client["External Webhook Client"] -->|"POST /v1/webhooks/{tenant_slug}/leads\nX-Imperion-Signature, X-Idempotency-Key"| API["FastAPI Edge & API\n(app/main.py, app/api/v1/)"]
    Operator["Tenant / Operator Client"] -->|"GET /v1/leads, /v1/leads/{id}\nPOST /v1/leads/{id}/replay"| API
    Monitor["Health Probe"] -->|"GET /health\nGET /health/ready"| API

    API -->|"SET LOCAL app.current_tenant_id\nAsync SQLAlchemy 2.0 (app/database.py)"| PG[("PostgreSQL 15+\nRLS-Enforced Tables\n(tenants, leads, lead_notes,\nqualification_results, outbox_events)")]
    Beat["Celery Beat\nPeriodic Relay & SLA Sweep\n(every 5.0s, per-tenant RLS)"] -->|"Claim due/stale outbox rows\nFOR UPDATE SKIP LOCKED"| PG
    Beat -->|"Publish task IDs + tenant_id + correlation_id"| Redis[("Redis 7\nBroker & Result Backend")]

    Redis -->|"Consume tasks\nacks_late=True"| Worker["Celery Worker\n(app/workers/tasks.py)"]

    Worker -->|"SET LOCAL app.current_tenant_id\nRead Lead, Commit Score + Outbox"| PG
    Worker -->|"Qualify Lead\n(OPENAI_API_KEY or Local Mock)"| LLM["Mock / Real LLM Service\nPOST /mock-llm/qualify"]
    Worker -->|"POST with X-Delivery-ID &\nX-Correlation-ID"| CRM["Mock / Tenant CRM\nPOST /mock-crm/leads"]
```

### Why This Architecture Is Needed
- **Webhook bursts vs. slow downstream APIs:** Webhook providers enforce tight HTTP timeouts and retry aggressively. Calling an LLM or external CRM synchronously inside a FastAPI route blocks workers, exceeds the `< 50ms` edge latency target, and triggers cascading retries.
- **Defense-in-depth multi-tenancy:** Application `WHERE tenant_id = ...` clauses can be accidentally omitted (as already demonstrated by a bug in `app/services/legacy_processor.py`). PostgreSQL RLS ensures the database itself blocks cross-tenant reads or writes when a non-superuser role is used.
- **Split-brain prevention:** Writing to PostgreSQL and calling an external HTTP CRM are two separate failure domains. A Transactional Outbox lets PostgreSQL commit the qualification result and delivery intent atomically in one database transaction, while workers and Beat handle at-least-once HTTP delivery and crash recovery.

---

## 2. Request Lifecycle: Incoming Webhook to CRM Delivery

### Lead Processing Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant C as Webhook Client
    participant API as FastAPI Edge (Planned)
    participant DB as PostgreSQL + RLS
    participant R as Redis Broker
    participant W as Celery Worker (Planned)
    participant LLM as Mock/Real LLM
    participant CRM as Mock/Tenant CRM

    C->>API: POST /v1/webhooks/{tenant_slug}/leads (raw JSON + X-Imperion-Signature + X-Idempotency-Key)
    API->>API: Read raw body bytes; lookup tenant by slug
    API->>API: Verify HMAC-SHA256 via hmac.compare_digest (401 on failure)
    API->>DB: BEGIN; SET LOCAL app.current_tenant_id = tenant.id
    API->>DB: INSERT INTO leads ... ON CONFLICT DO NOTHING RETURNING id, status
    alt New lead inserted
        API->>DB: INSERT INTO outbox_events (LEAD_QUALIFICATION_REQUESTED, DISPATCH_PENDING)
        API->>DB: COMMIT
        API-->>C: 202 Accepted (lead_id, status=INGESTED, enqueue_intent_created=true)
    else Duplicate request (conflict / existing idempotency key)
        DB-->>API: 0 rows inserted; select existing lead (409 on payload/key mismatch)
        API->>DB: COMMIT
        API-->>C: 200 OK (existing lead_id, duplicate=true, enqueue_intent_created=false)
    end

    Beat->>DB: Periodic reconcile_outbox (every 5.0s, per tenant SET LOCAL)
    Beat->>R: Enqueue qualify_lead(lead_id, tenant_id, correlation_id) + mark ENQUEUED
    R->>W: Deliver qualify_lead(lead_id, tenant_id, correlation_id)
    W->>DB: BEGIN; SET LOCAL app.current_tenant_id = tenant_id
    W->>DB: Load lead (idempotent check: skip if already SCORED/DISPATCHED)
    W->>LLM: POST /mock-llm/qualify (retry on 429/502/503/504; max 2 self-corrections on bad JSON)
    LLM-->>W: Validated Pydantic QualificationOutput (score, tier, intent_category, reasoning)
    W->>DB: Insert qualification_results + Update lead=DISPATCH_PENDING + Insert CRM_DELIVERY outbox (same TX)
    W->>DB: COMMIT

    Beat->>R: Next sweep relays CRM_DELIVERY -> dispatch_crm_delivery(outbox_id, tenant_id, correlation_id)
    R->>W: Deliver dispatch_crm_delivery(outbox_id, tenant_id, correlation_id)
    W->>DB: TX1 Claim outbox row (FOR UPDATE SKIP LOCKED, 90s lease) & commit
    W->>CRM: POST /mock-crm/leads (X-Delivery-ID, X-Correlation-ID) outside DB TX
    alt CRM 200 OK
        W->>DB: TX2 Mark outbox=DISPATCHED, lead=DISPATCHED; COMMIT
    else CRM 503 / timeout
        W->>DB: TX2 Increment attempts, record error, schedule next_retry_at; COMMIT
    end
```

---

## 3. FastAPI Router, Service, and Repository Responsibilities

### Implemented Application Layering
To keep HTTP handling thin, testable, and free of business/SQL sprawl, the codebase is organized into clear layers:

1. **API / Router Layer (`app/api/`):**
   - `POST /v1/webhooks/{tenant_slug}/leads` (`app/api/v1/webhooks.py`): Reads raw request bytes, verifies `X-Imperion-Signature`, enforces header bounds (`X-Idempotency-Key <= 255`, `X-Correlation-ID <= 128`), atomically persists the lead and `LEAD_QUALIFICATION_REQUESTED` outbox intent in PostgreSQL (returning `409 Conflict` on mismatched idempotency-key/payload reuse), and returns `202 Accepted` (`200 OK` on duplicate).
   - `GET /v1/leads`, `GET /v1/leads/{lead_id}`, `POST /v1/leads/{lead_id}/replay` (`app/api/v1/leads.py`): HMAC-authenticated (`app/api/deps.py`) tenant-scoped read, filter (`status`, `tier`, `limit`, `offset`), and CRM failure replay (`404 Not Found` on cross-tenant lookups).
   - `GET /health` & `GET /health/ready` (`app/main.py`, `app/api/v1/health.py`): Shallow liveness probe plus deep readiness probe verifying PostgreSQL, Redis, and active Celery workers.
2. **Core / Database Layer (`app/core/`, `app/database.py`):**
   - `app/core/security.py`: Raw-body webhook HMAC verification, canonical API request signing with timestamp replay window, and payload hashing.
   - `app/core/logging.py`: `contextvars`-backed single-line JSON log formatter with secret/PII redaction.
   - `app/database.py`: Pooled async SQLAlchemy 2.0 `AsyncEngine` (`build_engine`, `tenant_transaction`, `db_transaction`) plus `NullPool` `worker_session_factory` for Celery worker loops.
3. **Schemas Layer (`app/schemas/`):**
   - `webhook.py`, `lead.py`, `qualification.py`: Pydantic v2 validation for incoming webhooks, API responses, and strict `QualificationOutput` (`score` 0–100 `StrictInt`, `HOT|WARM|COLD`, `intent_category`, `reasoning <= 250`).
4. **Service / Domain Layer (`app/services/`):**
   - `webhook_ingestion.py`, `llm_client.py`, `qualification.py`, `outbox_relay.py`, `crm_dispatcher.py`, `readiness.py`, and refactored `legacy_processor.py`.
5. **Workers / Tasks Layer (`app/workers/`):**
   - `celery_app.py` and `tasks.py`: Celery worker tasks (`ping`, `qualify_lead`, `dispatch_crm_delivery`) and Beat periodic `reconcile_outbox` task (`OUTBOX_BEAT_INTERVAL_SECONDS = 5.0`).

### Why This Separation Is Needed
Separating HTTP transport from database transactions and external adapters allows unit testing Pydantic validation and HMAC logic without HTTP overhead, keeps transactions short inside FastAPI handlers, and prevents business logic from leaking into routers or Celery task wrappers.

---

## 4. Database Schema and Relationships

### Core Tables & Constraints (`app/models.py` + Alembic Migrations)

> **Rule:** `Base.metadata.create_all()` is **never** used during application startup. All schema objects, constraints, roles, and RLS policies are managed exclusively through reproducible Alembic migrations (`alembic/`).

1. **`tenants` (`Tenant`):**
   - `id` (`UUID`, PK), `slug` (`String(100)`, unique), `name` (`String(255)`), `webhook_secret` (`String(255)`), `crm_webhook_url` (`String(500)`, nullable), `created_at` (`DateTime(timezone=True)`).
2. **`leads` (`Lead`):**
   - `id` (`UUID`, PK), `tenant_id` (`UUID`, FK -> `tenants.id` `ON DELETE CASCADE`), `external_lead_id` (`String(255)`), `idempotency_key` (`String(255)`, nullable), `payload_hash` (`String(64)`, nullable), `name`, `company`, `email`, `message`, `source_metadata` (`JSONB`, default `{}`), `correlation_id` (`String(128)`, nullable), `status` (`String(50)`, default `"INGESTED"`), `failure_diagnostics` (`JSONB`, nullable), `failed_at` (`DateTime(timezone=True)`, nullable), `created_at`, `updated_at`.
   - Composite unique constraint `uq_leads_id_tenant_id` on `(id, tenant_id)` (target for child composite FKs), composite unique constraint `uq_leads_tenant_external_id` on `(tenant_id, external_lead_id)`, partial unique index `uq_leads_tenant_idempotency_key` on `(tenant_id, idempotency_key)` where `idempotency_key IS NOT NULL`, and check constraint `ck_leads_status` (`INGESTED`, `SCORED`, `DISPATCH_PENDING`, `DISPATCHED`, `DISPATCH_FAILED`, `FAILED_PERMANENT`).
3. **`lead_notes` (`LeadNote` — preserved for legacy compatibility):**
   - `id` (`UUID`, PK), `tenant_id` (`UUID`, FK -> `tenants.id` `ON DELETE CASCADE`, `NOT NULL`), `lead_id` (`UUID`, `NOT NULL`), `content` (`Text`), `created_at`.
   - Composite foreign key `fk_lead_notes_lead_tenant` on `(lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE` so child records cannot attach across tenants.
4. **`qualification_results` (`QualificationResult`):**
   - `id` (`UUID`, PK), `tenant_id` (`UUID`, FK -> `tenants.id` `ON DELETE CASCADE`, `NOT NULL`), `lead_id` (`UUID`, `NOT NULL`, unique per lead), `score` (`Integer`, `CHECK (score >= 0 AND score <= 100)`), `tier` (`String(16)`, `CHECK (tier IN ('HOT', 'WARM', 'COLD'))`), `intent_category` (`String(128)`, `NOT NULL`), `reasoning` (`String(250)`, `NOT NULL`), `raw_response` (`JSONB`, nullable), `model_name` (`String(100)`), `created_at`.
   - Composite foreign key `fk_qualification_results_lead_tenant` on `(lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE`.
5. **`outbox_events` (`OutboxEvent`):**
   - `id` (`UUID`, PK), `tenant_id` (`UUID`, FK -> `tenants.id` `ON DELETE CASCADE`, `NOT NULL`), `lead_id` (`UUID`, `NOT NULL`), `delivery_id` (`String(128)`, `NOT NULL`, unique), `event_type` (`String(64)`, `CHECK (event_type IN ('LEAD_QUALIFICATION_REQUESTED', 'CRM_DELIVERY'))`), `target_url` (`String(500)`), `payload` (`JSONB`), `correlation_id` (`String(128)`, nullable), `celery_task_id` (`String(128)`, nullable), `published_at` (`DateTime(timezone=True)`, nullable), `status` (`String(32)`, `CHECK (status IN ('DISPATCH_PENDING', 'ENQUEUED', 'DISPATCHED', 'DISPATCH_FAILED'))`), `attempts`, `max_attempts` (`5`), `last_error`, `last_http_status`, `next_retry_at`, `locked_at`, `locked_by`, `dispatched_at`, `created_at`, `updated_at`.
   - Composite foreign key `fk_outbox_events_lead_tenant` on `(lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE`.

### Why Explicit `tenant_id` and DB Constraints Are Needed
- Placing `tenant_id` directly on `leads`, `lead_notes`, `qualification_results`, and `outbox_events` allows simple, fast, indexed single-table RLS policies (`tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid`) without expensive cross-table joins inside policies.
- Database-level `CHECK` and `UNIQUE` constraints act as the final safety net against invalid tiers/scores and duplicate leads under concurrency.

---

## 5. PostgreSQL Row-Level Security (RLS) and Tenant Isolation

### Implemented Role Separation & Forced RLS Design
`docker-compose.yml` initializes `POSTGRES_USER: imperion` as a superuser (which implicitly bypasses RLS), so runtime traffic connects separately through `app_user`:
1. **Least-Privilege Application Role vs. Migration Role:**
   - **Database URL Separation:** `MIGRATION_DATABASE_URL` (using the schema-owner/bootstrap role `imperion`) is used **only** by `alembic upgrade head` to create tables, constraints, roles, and RLS policies. Runtime `DATABASE_URL` (used by FastAPI, Celery worker, Celery Beat, and integration tests) connects exclusively as `app_user`.
   - **Role Privileges:** An Alembic migration creates `app_user` with `NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS` (password supplied via environment configuration).
   - `app_user` is granted only minimal `SELECT, INSERT, UPDATE, DELETE` privileges on `leads`, `lead_notes`, `qualification_results`, and `outbox_events`, and `SELECT`-only access on `tenants` (solely for slug lookup and HMAC authentication; `app_user` cannot alter schema or mutate `tenants`).
   - Using `app_user` at runtime guarantees PostgreSQL RLS cannot be bypassed by application code.
2. **Transaction-Local Session Variable (`SET LOCAL`):**
   - On `leads`, `lead_notes`, `qualification_results`, and `outbox_events`:
     - `ALTER TABLE <table> ENABLE ROW LEVEL SECURITY;`
     - `ALTER TABLE <table> FORCE ROW LEVEL SECURITY;`
     - Policy:
       ```sql
       USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
       WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
       ```
   - When `app.current_tenant_id` is unset or empty, `NULLIF(..., '')::uuid` evaluates to `NULL`. Since `tenant_id = NULL` is never true in SQL, **any raw query lacking tenant context returns zero rows (for `SELECT`) and fails policy checks (for `INSERT`/`UPDATE`/`DELETE`)**.
3. **Connection Pool Safety:**
   - Every tenant-scoped database operation opens an explicit transaction (`async with session.begin():`) and executes `SET LOCAL app.current_tenant_id = :tid` (using parameterized `set_config('app.current_tenant_id', :tid, true)`).
   - PostgreSQL automatically resets `SET LOCAL` variables on `COMMIT` or `ROLLBACK`. Session-level `SET` is strictly prohibited, so pooled `asyncpg` connections returned to the pool can never leak tenant context to subsequent requests.
4. **Tenant Propagation & Authentication Across Layers:**
   - **Webhook Edge (`POST /v1/webhooks/{tenant_slug}/leads`):** Resolves `tenant` by `slug` (`SELECT` on `tenants`), verifies raw-body HMAC signature with `tenant.webhook_secret`, then opens a transaction with `SET LOCAL app.current_tenant_id = :tenant_id` to persist the lead.
   - **Tenant-Scoped Read/Replay APIs (`GET /v1/leads`, `GET /v1/leads/{lead_id}`, `POST /v1/leads/{lead_id}/replay`):** Never trust an unauthenticated `X-Tenant-ID` or `X-Tenant-Slug` header alone. Every request must present verifiable tenant authentication via `X-Imperion-Tenant` (`tenant_slug`), `X-Imperion-Timestamp` (bounded replay window), and `X-Imperion-Signature` (HMAC-SHA256 over `METHOD\nPATH\nQUERY\nTIMESTAMP\nBODY_SHA256` using `tenant.webhook_secret`, verified via `hmac.compare_digest`). Missing/invalid credentials return `401 Unauthorized`. Once authenticated, the FastAPI dependency opens the transaction with `SET LOCAL app.current_tenant_id = :tenant_id`; cross-tenant ID lookups return zero rows from RLS and map to `HTTP 404 Not Found`.
   - **Celery Workers & Beat:** Queue boundaries strip FastAPI request context. Every Celery task explicitly receives `tenant_id` (and `correlation_id`) and opens its DB transaction with `SET LOCAL app.current_tenant_id = :tenant_id`. Celery Beat's reconciliation sweep queries active `tenants.id` values and **iterates per tenant**, opening a separate `SET LOCAL app.current_tenant_id = :tenant_id` transaction for each tenant so Beat itself complies with RLS without needing `BYPASSRLS`.

### Why This Is Needed
Application-level filtering (`WHERE tenant_id = ...`) is fragile under developer mistakes. Enforcing RLS with `NOBYPASSRLS` + `SET LOCAL` guarantees that even a forgotten `WHERE` clause or raw SQL query cannot read or mutate another tenant's data.

---

## 6. HMAC Authentication and Idempotency

### Webhook Authentication
- **Endpoint:** `POST /v1/webhooks/{tenant_slug}/leads`
- **Raw Bytes Verification:** FastAPI reads `raw_body = await request.body()` *before* parsing JSON so whitespace/key-ordering differences cannot alter the digest.
- **Header & Signature Check:** Validates `X-Imperion-Signature` (supporting `sha256=<hex>` or raw `<hex>` computed with HMAC-SHA256 using `tenant.webhook_secret`).
- **Constant-Time Comparison:** Uses `hmac.compare_digest(expected_sig, provided_sig)` to prevent timing side-channel attacks.
- **Failure Behavior:** Unknown tenant slug, missing signature, or invalid signature uniformly return `401 Unauthorized` (`{"detail": "Invalid or missing webhook signature"}`) without leaking tenant existence or `webhook_secret`. `X-Idempotency-Key` (>255 chars) and `X-Correlation-ID` (>128 chars) are rejected with `422` only after authentication succeeds.

### Concurrency-Safe Idempotency & Crash Recovery
- **Why App-Only Check-Then-Insert Fails:** Under a burst of 50 identical concurrent requests within 200ms, two or more transactions run `SELECT ... WHERE external_lead_id = ...` simultaneously, all see `None`, and all try to `INSERT`, causing either duplicate rows or unhandled `IntegrityError` (`500`).
- **Database-Backed Atomic Upsert & `X-Idempotency-Key` Conflict Policy:**
  1. Compute `payload_hash = hashlib.sha256(canonical_json).hexdigest()` (`compute_payload_hash`) and enforce `UNIQUE (tenant_id, external_lead_id)` plus partial unique index `UNIQUE (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL`.
  2. Execute PostgreSQL `INSERT INTO leads (...) VALUES (...) ON CONFLICT DO NOTHING RETURNING id, status` inside `tenant_transaction`.
  3. **If a row is returned:** Insert a `LEAD_QUALIFICATION_REQUESTED` row in `outbox_events` (`status = 'DISPATCH_PENDING'`) within the **same database transaction**, commit, and return `202 Accepted`. Celery Beat's `reconcile_outbox` relay publishes it to Redis so webhook persistence and enqueue intent are crash-atomic.
  4. **If no row is returned (conflict):**
     - If `X-Idempotency-Key` was provided, query `SELECT * FROM leads WHERE tenant_id = :tid AND idempotency_key = :key`. If `existing.external_lead_id != incoming.external_lead_id` or `existing.payload_hash != incoming.payload_hash`, raise `409 Conflict`.
     - Otherwise, query by `(tenant_id, external_lead_id)` and return `409 Conflict` on `payload_hash` mismatch, or `200 OK` with `duplicate: true, enqueue_intent_created: false` and no new outbox event.
  5. No raw `IntegrityError` is ever allowed to escape to the client.
- **API / Broker Crash Recovery (Transactional Outbox Intent):**
  - Because `POST /v1/webhooks/{tenant_slug}/leads` writes `LEAD_QUALIFICATION_REQUESTED` to `outbox_events` in the same DB transaction as `leads` and never calls Redis directly on the request path, neither a Redis outage nor a worker crash can silently orphan an `INGESTED` lead. Beat (`reconcile_outbox`) relays pending and stale `ENQUEUED` intents past `OUTBOX_RECONCILE_SLA_SECONDS = 30`.
- **Non-Blocking Edge:** Measured local HTTP response time on `uvicorn` against live PostgreSQL 15 + RLS (`n=10` warm): `min=6.02ms`, `median=6.33ms`, `max=7.65ms`.

---

## 7. Celery, Redis, and Background Task Execution

### Implemented Celery & Redis Configuration (`app/workers/celery_app.py`)
- **Broker & Result Backend:** Redis (`CELERY_BROKER_URL` / `CELERY_RESULT_BACKEND`, falling back to `REDIS_URL`).
- **Worker Safety Settings:**
  - `task_serializer = "json"`, `result_serializer = "json"`, `accept_content = ["json"]` (no `pickle` serialization to prevent arbitrary code execution).
  - `task_acks_late = True` and `task_reject_on_worker_lost = True` so if a worker crashes mid-execution (e.g., `SIGKILL`), Redis redelivers the task to another worker rather than dropping it.
  - **Redis Visibility Timeout:** `broker_transport_options = {"visibility_timeout": 300}` (5 minutes), which is explicitly **greater than** `task_time_limit = 60` (`task_soft_time_limit = 45`). This ensures Redis never prematurely redelivers a healthy task before its hard limit expires, while guaranteeing unacknowledged tasks from abruptly terminated workers are still redelivered once the visibility window elapses.
  - `worker_prefetch_multiplier = 1` for fair dispatch under slow LLM/CRM calls.
  - **Outbox Lock Lease vs. HTTP Timeout:** `OUTBOX_LOCK_LEASE_SECONDS = 90` is configured strictly **greater than** `CRM_HTTP_TIMEOUT_SECONDS = 10` (and > `task_time_limit = 60`), so a healthy worker never loses its claim during a slow CRM response or timeout, while a crashed worker's `locked_at` claim expires cleanly and is recovered by subsequent Beat sweeps (`OUTBOX_BEAT_INTERVAL_SECONDS = 5.0`, `OUTBOX_RECONCILE_SLA_SECONDS = 30`).
- **Minimal Payloads & Context Propagation:**
  - Tasks receive only small primitive identifiers: `lead_id` / `outbox_id: str`, `tenant_id: str`, `correlation_id: str` (and `correlation_id` in Celery task headers). Large ORM objects are never serialized onto the queue.
- **Idempotent Task Execution:**
  - Because `acks_late=True` means at-least-once delivery, `qualify_lead` checks if the lead already has a `QualificationResult` (or is already in a post-ingestion status) before calling the LLM again, avoiding duplicate LLM calls and duplicate outbox rows.
- **Database Access Inside Celery:**
  - Celery worker tasks run async service functions inside `asyncio.run(...)` using `worker_session_factory()` (`app/database.py`), which builds a short-lived `NullPool` engine scoped to that task's event loop and opens transactions with `SET LOCAL app.current_tenant_id = :tenant_id`.

### Why This Is Needed
Without `acks_late=True`, JSON serialization, and idempotent task guards, a worker crash drops leads silently or duplicates downstream side effects upon redelivery.

---

## 8. LLM Adapter, Validation, and Retry Strategy

### Existing Mock Contract (`mock_services/main.py`)
- `POST /mock-llm/qualify` expects `QualifyRequest(lead_id, name, company, email, message)`.
- Intentionally returns HTTP `200` with **truncated/malformed JSON** (`'{"score": 82, "tier": "HOT", "intent_category": "enterprise'`) on every 7th request (`_llm_request_counter % 7 == 0`) or when `"TRIGGER_MALFORMED_JSON"` is present in `message`.

### Implemented LLM Adapter (`app/services/llm_client.py`)
- **Dual Mode Configuration:**
  - Default local Docker path: calls `settings.MOCK_LLM_URL` (`http://mock_services:8001/mock-llm/qualify`) deterministically offline.
  - Real LLM mode: when `OPENAI_API_KEY` is non-empty (and configured), calls the OpenAI-compatible chat/responses endpoint with structured JSON instructions using the API key from environment variables (never hardcoded or logged).
- **Enriched Prompt / Payload:** Includes `name`, `company`, `email`, `message`, and `source_metadata`.
- **Strict Pydantic Validation (`QualificationOutput`):**
  - `score`: `int` constrained to `0 <= score <= 100`
  - `tier`: `Literal["HOT", "WARM", "COLD"]`
  - `intent_category`: `str` (non-empty)
  - `reasoning`: `str` with `max_length=250`
  - HTTP `200` is **never** trusted without running `json.loads()` + `QualificationOutput.model_validate(...)`.

### Error Classification, Retry Limits & DLQ Strategy
| Failure Category | Trigger Examples | Handling Strategy |
| :--- | :--- | :--- |
| **Transient Upstream Failure** | HTTP `429`, `502`, `503`, `504`, `httpx.TimeoutException`, `httpx.NetworkError` | Retry via Celery with **exponential backoff + random jitter** (e.g., `base * 2^attempt + jitter`, bounded max retries such as 5). |
| **Malformed JSON / Schema Validation Failure** | `json.JSONDecodeError`, `pydantic.ValidationError` (even on HTTP `200`) | Bounded **self-correction retry loop** (maximum **2 correction attempts**), passing the validation/parse error feedback on real LLMs or re-querying the endpoint safely. |
| **Permanently Poisoned / Exhausted Payload** | Exceeds max self-correction attempts (2), exhausts max transient retries, non-retryable `4xx` (`400`/`422`), or missing required lead data | Persist durable diagnostics in PostgreSQL (`leads.status = 'FAILED_PERMANENT'`, `leads.failure_diagnostics` JSONB, `leads.failed_at`) **and** push a notification/index record to Redis DLQ (`dlq:qualification`) for operator alerting. |

### Permanent Failure Inspection & Recovery
- **Durable Record in PostgreSQL (Not Redis-Only):** Redis `dlq:qualification` acts only as a lightweight operational queue/notification feed; PostgreSQL (`leads.status = 'FAILED_PERMANENT'`, `leads.failure_diagnostics`, `leads.failed_at`) is the durable, RLS-enforced source of truth.
- **Operator Identification:** Operators inspect failed leads via `GET /v1/leads?status=FAILED_PERMANENT` or `GET /v1/leads/{lead_id}` (both returning `failure_diagnostics` containing `error_type`, `error_message`, `attempts`, `raw_snippet`, and `correlation_id`), or inspect the `dlq:qualification` Redis list for recent DLQ events.
- **CRM Replay Behavior:** `POST /v1/leads/{lead_id}/replay` re-triggers failed CRM deliveries (`CRM_DELIVERY` outbox rows in `DISPATCH_FAILED`), resetting the outbox row to `DISPATCH_PENDING` while preserving the deterministic `delivery_id` (`404` on cross-tenant lookup, `409 Conflict` if no CRM outbox exists or it is not in `DISPATCH_FAILED`). Permanently failed qualification leads (`FAILED_PERMANENT`) are surfaced with `failure_diagnostics` and `failed_at` via `GET /v1/leads?status=FAILED_PERMANENT` and `GET /v1/leads/{lead_id}`.

### Why This Is Needed
LLMs frequently return HTTP `200` with broken JSON or out-of-range fields (as simulated by `mock_llm_qualify`), while upstream rate limits (`429`) require jittered backoff so concurrent retries do not create a thundering herd.

---

## 9. Transactional Outbox and CRM Delivery Recovery

### Existing Mock CRM Contract (`mock_services/main.py`)
- `POST /mock-crm/leads` requires `X-Delivery-ID` (`400` if missing).
- Per `X-Delivery-ID`: attempts `1` and `2` return `503` (`service_unavailable`); attempt `3` returns `200` (`{"status": "synced", "crm_record_id": ...}`); attempt `4+` returns `409` (`duplicate_delivery_detected`) and increments `_crm_duplicate_conflicts`.

### State Machine & Outbox Flow Diagram

```mermaid
stateDiagram-v2
    [*] --> INGESTED: Webhook persisted
    INGESTED --> SCORED: Validated LLM result committed
    INGESTED --> FAILED_PERMANENT: Poisoned payload / max retries exhausted
    SCORED --> DISPATCH_PENDING: Outbox row committed in same TX
    DISPATCH_PENDING --> DISPATCHED: CRM returns 200 OK
    DISPATCH_PENDING --> DISPATCH_PENDING: Transient 503/timeout -> retry w/ backoff + same X-Delivery-ID
    DISPATCH_PENDING --> DISPATCH_FAILED: Max delivery attempts exhausted
    DISPATCH_FAILED --> DISPATCH_PENDING: Operator triggers POST /v1/leads/{id}/replay
```

### Implemented Outbox & Recovery Mechanics
1. **Atomic Commit:** Inside TX2 (`qualify_lead_for_tenant`), the qualification worker inserts `qualification_results` (`ON CONFLICT DO NOTHING`), creates the `CRM_DELIVERY` `outbox_events` row (`status = 'DISPATCH_PENDING'`, deterministic `delivery_id = f"dlv_{tenant_id}_{lead_id}"`), marks `leads.status = 'DISPATCH_PENDING'`, and marks the originating `LEAD_QUALIFICATION_REQUESTED` outbox row `DISPATCHED` in a single PostgreSQL transaction under `SET LOCAL app.current_tenant_id`. Beat's `reconcile_outbox` sweep then relays `CRM_DELIVERY` to `dispatch_crm_delivery`.
2. **Deterministic `X-Delivery-ID`:** Every retry and manual replay for a logical lead delivery reuses the exact same `outbox_events.delivery_id` in `X-Delivery-ID`.
3. **Two-Transaction Claim & Dispatch Pattern (No Open DB TX During HTTP I/O):**
   - **TX 1 (Claim):** Open a short transaction (`SET LOCAL app.current_tenant_id = :tenant_id`), run:
     ```sql
     SELECT id, delivery_id, target_url, payload, attempts, max_attempts, correlation_id
     FROM outbox_events
     WHERE id = :outbox_id
       AND status = 'DISPATCH_PENDING'
       AND (locked_at IS NULL OR locked_at < now() - make_interval(secs => :lease_seconds))
     FOR UPDATE SKIP LOCKED
     ```
     If a row is returned, set `locked_at = now()`, `locked_by = :worker_id`, and **commit TX 1 immediately**. If no row is returned, another worker holds an active lease or the item is no longer pending—exit cleanly.
   - **HTTP Call (Outside Any DB Transaction):** Execute `httpx.AsyncClient(timeout=CRM_HTTP_TIMEOUT_SECONDS).post(target_url, json=payload, headers={"X-Delivery-ID": delivery_id, "X-Correlation-ID": correlation_id})`. No database connection or row lock is held during network I/O.
   - **TX 2 (Finalize & Release Lock):** Open a short transaction (`SET LOCAL app.current_tenant_id = :tenant_id`), increment `attempts = attempts + 1`, record `last_http_status` and `last_error`, clear `locked_at = NULL`, `locked_by = NULL`, and apply the outcome:
     - **`2xx`:** Set `outbox_events.status = 'DISPATCHED'`, `dispatched_at = now()`, and `leads.status = 'DISPATCHED'`.
     - **`503` / `429` / `502` / `504` / timeout:** If `attempts < max_attempts`, keep `status = 'DISPATCH_PENDING'` and set `next_retry_at` with exponential backoff + jitter (retried with the exact same `X-Delivery-ID`); if `attempts >= max_attempts`, transition both `outbox_events` and `leads` to `DISPATCH_FAILED`.
     - **`409 Conflict`:** Inspect the response body/headers. Treat `409` as **already delivered** (`DISPATCHED`) **only** when the CRM response confirms duplicate delivery for the *same* `delivery_id` (e.g., `duplicate_delivery_detected` on a delivery that had prior attempts / crash-after-`200` recovery); otherwise, treat an unconfirmed `409` as a non-retryable conflict (`DISPATCH_FAILED`) for operator review.
4. **Expired Claim Recovery & Celery Beat Reconciliation Sweep:**
   - If a worker crashes mid-HTTP call, `locked_at` remains set until `OUTBOX_LOCK_LEASE_SECONDS` (`90s` > `10s` HTTP timeout) elapses, after which any retry or Beat sweep can re-claim the row in TX 1.
   - Beat runs every `OUTBOX_BEAT_INTERVAL_SECONDS` (`5.0s`) and **iterates per tenant** from `tenants`, opening a dedicated `SET LOCAL app.current_tenant_id = :tenant_id` transaction per tenant to claim both due `DISPATCH_PENDING` outbox rows and stale `ENQUEUED` rows past `OUTBOX_RECONCILE_SLA_SECONDS` (`30s`)—covering both `LEAD_QUALIFICATION_REQUESTED` and `CRM_DELIVERY`.
5. **Operator Replay (`POST /v1/leads/{lead_id}/replay`):**
   - Authenticated tenant-scoped endpoint that verifies the lead belongs to the authenticated tenant (`404` otherwise), resets a `DISPATCH_FAILED` outbox record back to `DISPATCH_PENDING` (preserving the deterministic `delivery_id` and clearing `locked_at`/`locked_by`), and enqueues dispatch. (For `FAILED_PERMANENT` leads, see Section 8 recovery.)

### Why This Is Needed
Without a Transactional Outbox + deterministic `X-Delivery-ID` + Beat sweep, a worker crash between PostgreSQL commit and HTTP delivery—or a prolonged CRM `503` storm—leaves the lead permanently `SCORED` in PostgreSQL and missing from the CRM (split-brain drift).

---

## 10. Legacy Processor (`app/services/legacy_processor.py`) Audit & Refactored Implementation

The starter file `app/services/legacy_processor.py` (`process_legacy_lead_forward`) was preserved and refactored cleanly rather than deleted. Below are all 7 concrete defects uncovered in the original starter implementation, alongside the implemented fixes and tests:

| # | Location (`legacy_processor.py`) | Original Defect & Why Unsafe | Impact (Concurrency / Isolation / Async / Failure) | Implemented Fix & Verification |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `process_legacy_lead_forward` (starter lookup) | `select(Lead).where(Lead.external_lead_id == external_lead_id)` omitted `Lead.tenant_id == tenant_id` and `SET LOCAL`. | **Cross-tenant data leak & corruption:** Tenant B sending the same `external_lead_id` reads and overwrites Tenant A's lead. | Calls `set_tenant_context(session, tenant_id)` and filters by `Lead.tenant_id == tenant_id`; verified in `tests/integration/test_legacy_processor.py`. |
| 2 | `process_legacy_lead_forward` (starter insert) | Check-then-insert (`SELECT` then `session.add(lead)`). | **Race condition:** Concurrent calls pass the `SELECT` simultaneously, creating duplicate leads or unhandled `IntegrityError`. | Replaced with atomic `pg_insert(Lead).on_conflict_do_nothing(constraint="uq_leads_tenant_external_id")`; verified via 10-way concurrent invocation in `test_legacy_processor.py`. |
| 3 | `process_legacy_lead_forward` (starter HTTP) | Synchronous `requests.post(...)` inside `async def`. | **Blocks the asyncio event loop:** Freezes concurrent FastAPI/worker tasks during slow CRM responses or timeouts. | Replaced `requests.post` with `async with httpx.AsyncClient(timeout=...)`; verified non-blocking event-loop responsiveness in `test_legacy_processor.py`. |
| 4 | `process_legacy_lead_forward` (starter notes read) | Accessed `lead.notes` after `await session.commit()` without eager loading. | **Runtime crash (`MissingGreenlet`):** SQLAlchemy attempts an implicit synchronous lazy load on an async session after commit expiration. | Eager-loads `.options(selectinload(Lead.notes))` inside the transaction before commit; verified with persisted `LeadNote` rows in `test_legacy_processor.py`. |
| 5 | `process_legacy_lead_forward` (starter headers) | Missing `X-Delivery-ID` header on CRM POST. | **Guaranteed `400 Bad Request`:** `mock_services/main.py` (`mock_crm_leads`) rejects requests lacking `X-Delivery-ID`. | Generates deterministic `delivery_id = f"dlv_{tenant_id}_{lead.id}"` and sends `X-Delivery-ID` + `X-Correlation-ID`; verified in `test_legacy_processor.py`. |
| 6 | `process_legacy_lead_forward` (starter error block) | Swallowed all `Exception`s (`logger.warning`) and returned `{"forwarded": True, "crm_response": None}`. | **Silent data loss / split-brain:** Caller believes forwarding succeeded even when CRM returned `503` or timed out. | Persists `CRM_DELIVERY` row in `outbox_events`, returns `forwarded=False, queued=True` on queued/failed delivery; verified against `503` in `test_legacy_processor.py`. |
| 7 | `process_legacy_lead_forward` (starter logging) | Used unstructured stdlib logging and no tenant/RLS transaction context setup. | **Poor observability & missing DB guard:** Logs lack `correlation_id`/`tenant_id`/`lead_id` JSON fields; no `SET LOCAL` tenant context. | Emits structured JSON via `log_event(...)` and enforces `set_tenant_context` inside active transactions. |

### Integration & Compatibility Summary
- Preserved signature `async def process_legacy_lead_forward(session: AsyncSession, tenant_id: UUID, raw_payload: dict[str, Any], correlation_id: str | None = None, *, dispatch_immediately: bool = False, http_client: httpx.AsyncClient | None = None) -> dict[str, Any]` with helper functions `normalize_legacy_payload` and `build_legacy_crm_payload`.
- `dispatch_immediately=False` (default) writes `Lead` + `CRM_DELIVERY` `OutboxEvent` safely for Beat/worker delivery; `dispatch_immediately=True` forwards asynchronously via `httpx.AsyncClient` and updates outbox/lead state under tenant RLS.

---

## 11. Logging, Correlation IDs, and Health Checks

### Structured JSON Logging (`app/core/logging.py`)
- Both FastAPI and Celery workers configure `StructuredJsonFormatter`, emitting single-line JSON containing:
  - `timestamp` (ISO-8601 UTC)
  - `level` (`INFO`, `WARNING`, `ERROR`, etc.)
  - `correlation_id`
  - `tenant_id` (when applicable)
  - `lead_id` (when applicable)
  - `event` (stable event name, e.g., `webhook.lead_ingested`, `outbox.relayed`, `qualification.succeeded`, `crm.dispatched`, `crm.dispatch_failed`)
- **Correlation Propagation:**
  - FastAPI `correlation_id_middleware` extracts `X-Correlation-ID` (or generates a UUID4), binds it via `contextvars` (`log_context`), and echoes `X-Correlation-ID` in response headers. It propagates through `leads.correlation_id` / `outbox_events.correlation_id`, Celery task args and headers, and outbound CRM `X-Correlation-ID` headers.
- **Secret & PII Hygiene:** `_SENSITIVE_FIELDS` drops `webhook_secret`, `secret`, `password`, `authorization`, `api_key`, `openai_api_key`, `signature`, `x-imperion-signature`, `email`, `message`, `raw_body`, and `payload` from structured log extras.

### Health & Deep Readiness Checks
- **Liveness:** `GET /health` returns `{"status": "booted"}`.
- **Deep Readiness:** `GET /health/ready` (`app/services/readiness.py`) runs concurrently:
  1. **PostgreSQL:** `SELECT 1` over the async SQLAlchemy pool.
  2. **Redis:** `PING` via `redis.asyncio`.
  3. **Celery Worker:** `celery_app.control.ping(timeout=1.5)` confirming at least one responsive worker is online.
  - Returns `200 OK` when all three pass, or `503 Service Unavailable` when any check fails (without leaking URLs or credentials).

---

## 12. Docker Compose Service Architecture

### Implemented Services (`docker-compose.yml`)
1. `postgres` (`postgres:15-alpine`, DB `imperion_leads`, user `imperion`, mapped `5433:5432`, healthchecked).
2. `redis` (`redis:7-alpine`, port `6379:6379`, healthchecked).
3. `mock_services` (FastAPI mock LLM + mock CRM on port `8001`, healthchecked).
4. `migrate` (one-shot Alembic runner executing `alembic upgrade head` using `MIGRATION_DATABASE_URL` after `postgres` is healthy, `restart: "no"`).
5. `api` (FastAPI app on port `8000`, `env_file: .env`, runtime `DATABASE_URL` as `app_user`, waits for `migrate: service_completed_successfully`).
6. `celery_worker` (`celery -A app.workers.celery_app:celery_app worker --loglevel=info --concurrency=2`, waits for `migrate: service_completed_successfully`).
7. `celery_beat` (`celery -A app.workers.celery_app:celery_app beat --loglevel=info`, waits for `migrate: service_completed_successfully`).

### Why This Is Needed
Reviewers verify the system with `cp .env.example .env && docker compose up --build -d && docker compose exec api pytest -v`. Running migrations automatically (via a `migrate` service/entrypoint) and running `celery_worker` + `celery_beat` inside Compose guarantees the entire async pipeline and readiness checks work out of the box with zero manual intervention.

---

## 13. Implemented Test Suite Strategy

Tests strictly separate **unit tests** (`tests/unit/`) from **live-service integration tests** (`tests/integration/`), running against real local Docker PostgreSQL 15, Redis 7, Celery worker/Beat subprocesses, and `imperion-mock-services` without mocking PostgreSQL or Redis:

1. **Unit Tests (`tests/unit/`):**
   - `test_models_metadata.py`: Schema constraints and composite FK metadata checks.
   - `test_webhook_security.py`: Raw-body HMAC-SHA256 verification and deterministic payload hashing.
   - `test_celery_config.py`: JSON-only serialization, `acks_late`, time limits, env fallback/override validation, eager execution.
   - `test_qualification_pipeline.py`: Strict `QualificationOutput` validation, transient/malformed/permanent error classification, `self.settings.OPENAI_MODEL` injection, max 2 self-correction retries, exponential backoff + jitter (`MockTransport` HTTP).
   - `test_structured_logging.py`: Required JSON fields (`timestamp`, `level`, `correlation_id`, `tenant_id`, `lead_id`, `event`) and secret/PII dropping.
2. **Integration Tests (`tests/integration/`):**
   - `test_database_rls.py`: Clean-DB `alembic upgrade head`, `app_user` `NOBYPASSRLS` checks, cross-tenant RLS blocks (`42501`), `pool_size=1` connection-reuse isolation, composite FK `23503` protection.
   - `test_webhook_ingestion.py`: `401` uniform auth failure, `422` header bounds, `202`/`200`/`409` idempotency rules, `30`-request and `50`-request concurrent bursts (`1` created + `29`/`49` duplicates, `0` errors), concurrent unique-constraint collision tests. *(Note: the 50-request test verifies concurrency correctness via `ASGITransport` against live PostgreSQL; it does not enforce a `< 200ms` total wall-clock performance bound in pytest.)*
   - `test_celery_worker.py`, `test_outbox_relay.py`, `test_qualification_pipeline.py`: Live Redis + Celery worker execution, `TRIGGER_MALFORMED_JSON` -> 3 attempts -> `FAILED_PERMANENT` + Redis DLQ, `FOR UPDATE SKIP LOCKED` concurrent relay claims, lease-expiry/stale recovery.
   - `test_crm_delivery.py`: Live `mock-crm` `503 -> 503 -> 200` recovery with zero `duplicate_conflicts`, concurrent dispatch `MockTransport` claim test, DLQ + replay, expired-lease `409` handling.
   - `test_tenant_apis.py` & `test_readiness.py`: HMAC tenant auth (`401`), list/filter pagination, cross-tenant `404` on fetch/replay, `/health/ready` (`503` without worker/Redis, `200` with live worker).
   - `test_legacy_processor.py` & `test_end_to_end_pipeline.py`: Legacy 7-defect verification plus full Webhook -> Beat -> Worker -> mock-llm -> CRM (`503x2 -> 200`) -> `GET /v1/leads/{id}` + JSON correlation log propagation.

---

## 14. Implemented Summary & Observed Verification

- **Alembic Migrations (`alembic/versions/`):**
  1. `9b7c85a45703_initial_schema_roles_and_rls.py` — initial schema (`tenants`, `leads`, `lead_notes`, `qualification_results`, `outbox_events`), `app_user` role, forced PostgreSQL RLS.
  2. `6e701a49dd0b_enforce_composite_tenant_lead_foreign_.py` — composite `(lead_id, tenant_id)` FKs referencing `leads(id, tenant_id)`.
  3. `6ac3ddc7cd60_add_outbox_relay_states_and_metadata.py` — `event_type`, `celery_task_id`, `published_at`, `ENQUEUED` state on `outbox_events`.
- **Docker Build & Compose (`docker-compose.yml`, `Dockerfile`, `requirements.txt`):**
  - Added one-shot `migrate` service (`alembic upgrade head`) with `api`, `celery_worker`, and `celery_beat` depending on `migrate: condition: service_completed_successfully`.
  - Pinned `opentelemetry-api>=1.44.0,<1.46.0` in `requirements.txt` and `mock_services/requirements.txt` after catching a live container crash with `fastapi 0.165.1` + `opentelemetry-api 1.46.0`.
  - Built `imperion-api:latest` via `docker build -t imperion-api .` cleanly.
- **Verified Results (Latest Run):**
  - `alembic check`: `No new upgrade operations detected.` (`6ac3ddc7cd60 (head)`).
  - `pytest -v`: **55 passed in 25.52s** (`55 collected`, `0 failed`, `0 skipped`, `0 warnings`) against live Docker PostgreSQL 15.20, Redis 7.4.12, Celery worker/Beat subprocesses, and `imperion-mock-services`.
  - Single-request local webhook edge HTTP latency (`uvicorn` on `127.0.0.1` -> `app_user` + PostgreSQL 15 RLS, `n=10` warm): `min=6.02ms`, `median=6.33ms`, `max=7.65ms`.
- **Known Verification Limitations:**
  - `test_50_concurrent_identical_webhooks_create_one_lead_and_one_intent` proves concurrency correctness (1 created + 49 duplicates, 1 lead, 1 outbox intent, zero 500s) against real PostgreSQL, and does not independently verify a `< 200ms` 50-request wall-clock SLA.
  - `docker build -t imperion-api .` succeeded, whereas a full clean `docker compose up --build -d && docker compose exec api pytest -v` run has not been executed on this host because standalone `imperion-postgres`, `imperion-redis`, and `imperion-mock-services` containers occupy ports `5433`, `6379`, and `8001`.
