from sqlalchemy import CheckConstraint, UniqueConstraint

from app.models import Base, Lead, LeadNote, OutboxEvent, QualificationResult, Tenant


def test_all_expected_tables_registered() -> None:
    expected = {
        "tenants",
        "leads",
        "lead_notes",
        "qualification_results",
        "outbox_events",
    }
    assert expected.issubset(set(Base.metadata.tables.keys()))


def test_lead_columns_and_constraints() -> None:
    table = Lead.__table__
    expected_columns = {
        "id",
        "tenant_id",
        "external_lead_id",
        "idempotency_key",
        "payload_hash",
        "name",
        "company",
        "email",
        "message",
        "source_metadata",
        "correlation_id",
        "status",
        "failure_diagnostics",
        "failed_at",
        "created_at",
        "updated_at",
    }
    assert expected_columns.issubset(set(table.c.keys()))

    unique_constraints = {
        c.name: tuple(col.name for col in c.columns)
        for c in table.constraints
        if isinstance(c, UniqueConstraint)
    }
    assert unique_constraints.get("uq_leads_tenant_external_id") == (
        "tenant_id",
        "external_lead_id",
    )

    index_names = {idx.name for idx in table.indexes}
    assert "uq_leads_tenant_idempotency_key" in index_names
    assert "ix_leads_tenant_status" in index_names

    check_names = {
        c.name for c in table.constraints if isinstance(c, CheckConstraint)
    }
    assert "ck_leads_status" in check_names


def test_lead_note_has_tenant_ownership() -> None:
    table = LeadNote.__table__
    assert "tenant_id" in table.c
    assert table.c.tenant_id.nullable is False
    fk_targets = {fk.target_fullname for fk in table.c.tenant_id.foreign_keys}
    assert "tenants.id" in fk_targets


def test_qualification_result_constraints() -> None:
    table = QualificationResult.__table__
    expected_columns = {
        "id",
        "tenant_id",
        "lead_id",
        "score",
        "tier",
        "intent_category",
        "reasoning",
        "raw_response",
        "model_name",
        "created_at",
    }
    assert expected_columns.issubset(set(table.c.keys()))
    assert table.c.reasoning.type.length == 250

    check_names = {
        c.name for c in table.constraints if isinstance(c, CheckConstraint)
    }
    assert "ck_qualification_results_score_range" in check_names
    assert "ck_qualification_results_tier" in check_names


def test_outbox_event_constraints() -> None:
    table = OutboxEvent.__table__
    expected_columns = {
        "id",
        "tenant_id",
        "lead_id",
        "delivery_id",
        "target_url",
        "payload",
        "correlation_id",
        "status",
        "attempts",
        "max_attempts",
        "last_error",
        "last_http_status",
        "next_retry_at",
        "locked_at",
        "locked_by",
        "dispatched_at",
        "created_at",
        "updated_at",
    }
    assert expected_columns.issubset(set(table.c.keys()))

    check_names = {
        c.name for c in table.constraints if isinstance(c, CheckConstraint)
    }
    assert "ck_outbox_events_status" in check_names
    index_names = {idx.name for idx in table.indexes}
    assert "ix_outbox_events_tenant_status_retry" in index_names
    assert "ix_outbox_events_lead_id" in index_names


def test_tenant_model_preserved() -> None:
    table = Tenant.__table__
    assert {"id", "slug", "name", "webhook_secret", "crm_webhook_url", "created_at"}.issubset(
        set(table.c.keys())
    )
