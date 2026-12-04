import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError, ProgrammingError

from app.config import Settings
from app.database import (
    build_engine,
    build_sessionmaker,
    db_transaction,
    tenant_transaction,
)
from app.models import Lead, LeadNote, OutboxEvent, QualificationResult, Tenant

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_urls() -> tuple[str, str]:
    loaded = Settings()
    migration_url = os.environ.get("MIGRATION_DATABASE_URL") or loaded.MIGRATION_DATABASE_URL
    runtime_url = os.environ.get("DATABASE_URL") or loaded.DATABASE_URL
    if not migration_url or not runtime_url:
        pytest.fail("MIGRATION_DATABASE_URL and DATABASE_URL must be configured for integration tests")
    return migration_url, runtime_url


@pytest_asyncio.fixture
async def pg_engines():
    migration_url, runtime_url = _get_urls()
    admin_engine = build_engine(migration_url, pool_size=2, max_overflow=0)
    app_engine = build_engine(runtime_url, pool_size=1, max_overflow=0)
    try:
        yield admin_engine, app_engine
    finally:
        await app_engine.dispose()
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_database_connection_and_role_identity(pg_engines) -> None:
    admin_engine, app_engine = pg_engines
    async with admin_engine.connect() as conn:
        admin_res = (await conn.execute(text("SELECT current_user, 1"))).one()
        assert admin_res[1] == 1

    async with app_engine.connect() as conn:
        app_res = (await conn.execute(text("SELECT current_user, 1"))).one()
        assert app_res[1] == 1
        assert app_res[0] != admin_res[0]


@pytest.mark.asyncio
async def test_migration_upgrade_on_clean_database() -> None:
    migration_url, runtime_url = _get_urls()
    parsed_mig = make_url(migration_url)
    parsed_app = make_url(runtime_url)
    clean_db = f"imperion_clean_{uuid.uuid4().hex[:8]}"

    admin_engine = build_engine(migration_url, pool_size=1, max_overflow=0)
    try:
        async with admin_engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit_conn.execute(text(f'CREATE DATABASE "{clean_db}"'))

        clean_mig_url = parsed_mig.set(database=clean_db).render_as_string(hide_password=False)
        clean_app_url = parsed_app.set(database=clean_db).render_as_string(hide_password=False)

        env = os.environ.copy()
        env["MIGRATION_DATABASE_URL"] = clean_mig_url
        env["DATABASE_URL"] = clean_app_url
        if parsed_app.username:
            env["APP_DB_USER"] = parsed_app.username
        if parsed_app.password:
            env["APP_DB_PASSWORD"] = parsed_app.password

        proc = subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"Alembic upgrade failed: {proc.stderr}\n{proc.stdout}"

        verify_engine = build_engine(clean_mig_url, pool_size=1, max_overflow=0)
        try:
            async with verify_engine.connect() as conn:
                tables = set(
                    (
                        await conn.execute(
                            text(
                                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert {
                    "alembic_version",
                    "tenants",
                    "leads",
                    "lead_notes",
                    "qualification_results",
                    "outbox_events",
                }.issubset(tables)

                rls_rows = (
                    await conn.execute(
                        text(
                            "SELECT relname, relrowsecurity, relforcerowsecurity "
                            "FROM pg_class WHERE relname IN ('leads', 'lead_notes', 'qualification_results', 'outbox_events')"
                        )
                    )
                ).all()
                assert len(rls_rows) == 4
                for _, enabled, forced in rls_rows:
                    assert enabled is True
                    assert forced is True
        finally:
            await verify_engine.dispose()
    finally:
        async with admin_engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": clean_db},
            )
            await autocommit_conn.execute(text(f'DROP DATABASE IF EXISTS "{clean_db}"'))
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_app_user_cannot_bypass_rls_or_escalate_privileges(pg_engines) -> None:
    _, app_engine = pg_engines
    async with app_engine.connect() as conn:
        role_row = (
            await conn.execute(
                text(
                    "SELECT rolsuper, rolbypassrls, rolcreatedb, rolcreaterole "
                    "FROM pg_roles WHERE rolname = current_user"
                )
            )
        ).one()
        assert role_row.rolsuper is False
        assert role_row.rolbypassrls is False
        assert role_row.rolcreatedb is False
        assert role_row.rolcreaterole is False

    app_factory = build_sessionmaker(app_engine)
    async with db_transaction(app_factory) as session:
        with pytest.raises((ProgrammingError, DBAPIError)):
            await session.execute(text("ALTER TABLE leads DISABLE ROW LEVEL SECURITY"))

    async with db_transaction(app_factory) as session:
        with pytest.raises((ProgrammingError, DBAPIError)):
            await session.execute(
                text(
                    "INSERT INTO tenants (id, slug, name, webhook_secret) "
                    "VALUES (:id, :slug, 'Unauthorized', 'secret')"
                ),
                {"id": uuid.uuid4(), "slug": f"bad-{uuid.uuid4().hex[:6]}"},
            )


@pytest.mark.asyncio
async def test_rls_tenant_isolation_and_missing_context_and_pool_reuse(pg_engines) -> None:
    admin_engine, app_engine = pg_engines
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    tenant_a_id = uuid.uuid4()
    tenant_b_id = uuid.uuid4()
    suffix = uuid.uuid4().hex[:8]

    async with admin_factory() as session:
        async with session.begin():
            session.add_all(
                [
                    Tenant(
                        id=tenant_a_id,
                        slug=f"tenant-a-{suffix}",
                        name="Tenant A",
                        webhook_secret="test-secret-a",
                    ),
                    Tenant(
                        id=tenant_b_id,
                        slug=f"tenant-b-{suffix}",
                        name="Tenant B",
                        webhook_secret="test-secret-b",
                    ),
                ]
            )

    try:
        lead_a_id = uuid.uuid4()
        lead_b_id = uuid.uuid4()

        async with tenant_transaction(tenant_a_id, app_factory) as session:
            lead_a = Lead(
                id=lead_a_id,
                tenant_id=tenant_a_id,
                external_lead_id=f"ext-{suffix}",
                name="Alice",
                company="Alpha Corp",
                email="alice@alpha.example",
                message="Interested",
                status="INGESTED",
            )
            session.add(lead_a)
            await session.flush()
            session.add(
                LeadNote(
                    tenant_id=tenant_a_id,
                    lead_id=lead_a_id,
                    content="Note A",
                )
            )
            session.add(
                QualificationResult(
                    tenant_id=tenant_a_id,
                    lead_id=lead_a_id,
                    score=88,
                    tier="HOT",
                    intent_category="demo",
                    reasoning="Strong intent",
                )
            )
            session.add(
                OutboxEvent(
                    tenant_id=tenant_a_id,
                    lead_id=lead_a_id,
                    delivery_id=f"dlv_{tenant_a_id}_{lead_a_id}",
                    target_url="http://mock_services:8001/mock-crm/leads",
                    payload={"lead_id": str(lead_a_id)},
                )
            )

        async with tenant_transaction(tenant_b_id, app_factory) as session:
            lead_b = Lead(
                id=lead_b_id,
                tenant_id=tenant_b_id,
                external_lead_id=f"ext-{suffix}",
                name="Bob",
                company="Beta Corp",
                email="bob@beta.example",
                message="Pricing",
                status="INGESTED",
            )
            session.add(lead_b)
            await session.flush()
            session.add(
                LeadNote(
                    tenant_id=tenant_b_id,
                    lead_id=lead_b_id,
                    content="Note B",
                )
            )
            session.add(
                QualificationResult(
                    tenant_id=tenant_b_id,
                    lead_id=lead_b_id,
                    score=42,
                    tier="WARM",
                    intent_category="inquiry",
                    reasoning="Exploring options",
                )
            )
            session.add(
                OutboxEvent(
                    tenant_id=tenant_b_id,
                    lead_id=lead_b_id,
                    delivery_id=f"dlv_{tenant_b_id}_{lead_b_id}",
                    target_url="http://mock_services:8001/mock-crm/leads",
                    payload={"lead_id": str(lead_b_id)},
                )
            )

        # 1. Tenant A cannot read Tenant B's records across any tenant-owned table (no WHERE filter!)
        async with tenant_transaction(tenant_a_id, app_factory) as session:
            leads = (await session.execute(select(Lead))).scalars().all()
            notes = (await session.execute(select(LeadNote))).scalars().all()
            quals = (await session.execute(select(QualificationResult))).scalars().all()
            outbox = (await session.execute(select(OutboxEvent))).scalars().all()

            assert [l.id for l in leads] == [lead_a_id]
            assert [n.content for n in notes] == ["Note A"]
            assert [q.lead_id for q in quals] == [lead_a_id]
            assert [o.lead_id for o in outbox] == [lead_a_id]

            # Tenant A cannot fetch Tenant B by primary key
            cross_lead = (
                await session.execute(select(Lead).where(Lead.id == lead_b_id))
            ).scalar_one_or_none()
            assert cross_lead is None

        # 2. Tenant A cannot insert a row claiming Tenant B's tenant_id (RLS WITH CHECK -> 42501)
        with pytest.raises(DBAPIError) as exc_info:
            async with tenant_transaction(tenant_a_id, app_factory) as session:
                session.add(
                    Lead(
                        tenant_id=tenant_b_id,
                        external_lead_id=f"spoof-{suffix}",
                        name="Spoof",
                        company="Evil",
                        email="spoof@evil.example",
                        message="Attempt",
                    )
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "42501"

        # 3. Tenant A cannot update Tenant B's lead (RLS USING hides row -> rowcount == 0)
        async with tenant_transaction(tenant_a_id, app_factory) as session:
            upd_res = await session.execute(
                update(Lead).where(Lead.id == lead_b_id).values(name="Tampered")
            )
            assert upd_res.rowcount == 0

        async with admin_factory() as session:
            async with session.begin():
                bob_name = (
                    await session.execute(
                        select(Lead.name).where(Lead.id == lead_b_id)
                    )
                ).scalar_one()
                assert bob_name == "Bob"

        # 4. Tenant A cannot reassign its own lead's tenant_id to Tenant B (RLS WITH CHECK -> 42501)
        with pytest.raises(DBAPIError) as exc_info:
            async with tenant_transaction(tenant_a_id, app_factory) as session:
                await session.execute(
                    update(Lead)
                    .where(Lead.id == lead_a_id)
                    .values(tenant_id=tenant_b_id)
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "42501"

        # 5. Queries WITHOUT tenant context on the SAME pooled connection (pool_size=1) return 0 rows
        async with db_transaction(app_factory) as session:
            assert (await session.execute(select(Lead))).scalars().all() == []
            assert (await session.execute(select(LeadNote))).scalars().all() == []
            assert (await session.execute(select(QualificationResult))).scalars().all() == []
            assert (await session.execute(select(OutboxEvent))).scalars().all() == []

        # 6. Inserts WITHOUT tenant context are blocked by RLS (42501)
        with pytest.raises(DBAPIError) as exc_info:
            async with db_transaction(app_factory) as session:
                session.add(
                    Lead(
                        tenant_id=tenant_a_id,
                        external_lead_id=f"nocontext-{suffix}",
                        name="NoCtx",
                        company="None",
                        email="noctx@example.com",
                        message="Attempt",
                    )
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "42501"

        # 7. Reusing the single pooled connection for Tenant B sees ONLY Tenant B
        async with tenant_transaction(tenant_b_id, app_factory) as session:
            leads_b = (await session.execute(select(Lead))).scalars().all()
            assert [l.id for l in leads_b] == [lead_b_id]
    finally:
        async with admin_factory() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                    {"a": tenant_a_id, "b": tenant_b_id},
                )


@pytest.mark.asyncio
async def test_composite_fk_prevents_cross_tenant_child_references(pg_engines) -> None:
    admin_engine, app_engine = pg_engines
    admin_factory = build_sessionmaker(admin_engine)
    app_factory = build_sessionmaker(app_engine)

    tenant_a_id = uuid.uuid4()
    tenant_b_id = uuid.uuid4()
    suffix = uuid.uuid4().hex[:8]

    async with admin_factory() as session:
        async with session.begin():
            session.add_all(
                [
                    Tenant(
                        id=tenant_a_id,
                        slug=f"fk-a-{suffix}",
                        name="FK Tenant A",
                        webhook_secret="secret-fk-a",
                    ),
                    Tenant(
                        id=tenant_b_id,
                        slug=f"fk-b-{suffix}",
                        name="FK Tenant B",
                        webhook_secret="secret-fk-b",
                    ),
                ]
            )

    try:
        lead_a_id = uuid.uuid4()
        lead_b_id = uuid.uuid4()
        note_a_id = uuid.uuid4()
        qual_a_id = uuid.uuid4()
        outbox_a_id = uuid.uuid4()

        async with tenant_transaction(tenant_a_id, app_factory) as session:
            session.add(
                Lead(
                    id=lead_a_id,
                    tenant_id=tenant_a_id,
                    external_lead_id=f"fk-lead-a-{suffix}",
                    name="Alice FK",
                    company="Alpha",
                    email="alice.fk@alpha.example",
                    message="Hello",
                )
            )
            await session.flush()
            session.add(
                LeadNote(
                    id=note_a_id,
                    tenant_id=tenant_a_id,
                    lead_id=lead_a_id,
                    content="Valid same-tenant note",
                )
            )
            session.add(
                QualificationResult(
                    id=qual_a_id,
                    tenant_id=tenant_a_id,
                    lead_id=lead_a_id,
                    score=90,
                    tier="HOT",
                    intent_category="demo",
                    reasoning="Same tenant valid",
                )
            )
            session.add(
                OutboxEvent(
                    id=outbox_a_id,
                    tenant_id=tenant_a_id,
                    lead_id=lead_a_id,
                    delivery_id=f"dlv_fk_{tenant_a_id}_{lead_a_id}",
                    target_url="http://mock_services:8001/mock-crm/leads",
                    payload={"lead_id": str(lead_a_id)},
                )
            )

        async with tenant_transaction(tenant_b_id, app_factory) as session:
            session.add(
                Lead(
                    id=lead_b_id,
                    tenant_id=tenant_b_id,
                    external_lead_id=f"fk-lead-b-{suffix}",
                    name="Bob FK",
                    company="Beta",
                    email="bob.fk@beta.example",
                    message="Hi",
                )
            )

        # 1. Tenant A cannot insert LeadNote with tenant_id=A referencing Tenant B's lead_id (FK -> 23503)
        with pytest.raises(IntegrityError) as exc_info:
            async with tenant_transaction(tenant_a_id, app_factory) as session:
                session.add(
                    LeadNote(
                        tenant_id=tenant_a_id,
                        lead_id=lead_b_id,
                        content="Cross-tenant note",
                    )
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "23503"

        # 2. Tenant A cannot insert QualificationResult referencing Tenant B's lead_id (FK -> 23503)
        with pytest.raises(IntegrityError) as exc_info:
            async with tenant_transaction(tenant_a_id, app_factory) as session:
                session.add(
                    QualificationResult(
                        tenant_id=tenant_a_id,
                        lead_id=lead_b_id,
                        score=75,
                        tier="WARM",
                        intent_category="hijack",
                        reasoning="Cross-tenant qualification",
                    )
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "23503"

        # 3. Tenant A cannot insert OutboxEvent referencing Tenant B's lead_id (FK -> 23503)
        with pytest.raises(IntegrityError) as exc_info:
            async with tenant_transaction(tenant_a_id, app_factory) as session:
                session.add(
                    OutboxEvent(
                        tenant_id=tenant_a_id,
                        lead_id=lead_b_id,
                        delivery_id=f"dlv_cross_{tenant_a_id}_{lead_b_id}",
                        target_url="http://mock_services:8001/mock-crm/leads",
                        payload={"lead_id": str(lead_b_id)},
                    )
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "23503"

        # 4. Tenant A cannot update existing child records to reference Tenant B's lead_id (FK -> 23503)
        for model_cls, child_id in (
            (LeadNote, note_a_id),
            (QualificationResult, qual_a_id),
            (OutboxEvent, outbox_a_id),
        ):
            with pytest.raises(IntegrityError) as exc_info:
                async with tenant_transaction(tenant_a_id, app_factory) as session:
                    await session.execute(
                        update(model_cls)
                        .where(model_cls.id == child_id)
                        .values(lead_id=lead_b_id)
                    )
            assert getattr(exc_info.value.orig, "sqlstate", None) == "23503"
    finally:
        async with admin_factory() as session:
            async with session.begin():
                await session.execute(
                    text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                    {"a": tenant_a_id, "b": tenant_b_id},
                )
