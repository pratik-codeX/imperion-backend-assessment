"""enforce composite tenant lead foreign keys

Revision ID: 6e701a49dd0b
Revises: 9b7c85a45703
Create Date: 2026-12-04 20:31:57.895479

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '6e701a49dd0b'
down_revision: Union[str, Sequence[str], None] = '9b7c85a45703'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    conn = op.get_bind()
    for child_table in ("lead_notes", "qualification_results", "outbox_events"):
        mismatch_count = conn.execute(
            sa.text(
                f"""
                SELECT count(*)
                FROM {child_table} AS c
                LEFT JOIN leads AS l ON l.id = c.lead_id
                WHERE l.id IS NULL OR l.tenant_id <> c.tenant_id
                """
            )
        ).scalar_one()
        if mismatch_count:
            raise RuntimeError(
                f"Cannot enforce composite tenant FK on '{child_table}': detected "
                f"{mismatch_count} orphaned or cross-tenant child record(s) "
                "(missing parent lead or child.tenant_id != leads.tenant_id)."
            )

    op.create_unique_constraint('uq_leads_id_tenant_id', 'leads', ['id', 'tenant_id'])

    op.drop_constraint('lead_notes_lead_id_fkey', 'lead_notes', type_='foreignkey')
    op.create_foreign_key(
        'fk_lead_notes_lead_tenant',
        'lead_notes',
        'leads',
        ['lead_id', 'tenant_id'],
        ['id', 'tenant_id'],
        ondelete='CASCADE',
    )

    op.drop_constraint('outbox_events_lead_id_fkey', 'outbox_events', type_='foreignkey')
    op.create_foreign_key(
        'fk_outbox_events_lead_tenant',
        'outbox_events',
        'leads',
        ['lead_id', 'tenant_id'],
        ['id', 'tenant_id'],
        ondelete='CASCADE',
    )

    op.drop_constraint('qualification_results_lead_id_fkey', 'qualification_results', type_='foreignkey')
    op.create_foreign_key(
        'fk_qualification_results_lead_tenant',
        'qualification_results',
        'leads',
        ['lead_id', 'tenant_id'],
        ['id', 'tenant_id'],
        ondelete='CASCADE',
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_constraint('fk_qualification_results_lead_tenant', 'qualification_results', type_='foreignkey')
    op.create_foreign_key(
        'qualification_results_lead_id_fkey',
        'qualification_results',
        'leads',
        ['lead_id'],
        ['id'],
        ondelete='CASCADE',
    )

    op.drop_constraint('fk_outbox_events_lead_tenant', 'outbox_events', type_='foreignkey')
    op.create_foreign_key(
        'outbox_events_lead_id_fkey',
        'outbox_events',
        'leads',
        ['lead_id'],
        ['id'],
        ondelete='CASCADE',
    )

    op.drop_constraint('fk_lead_notes_lead_tenant', 'lead_notes', type_='foreignkey')
    op.create_foreign_key(
        'lead_notes_lead_id_fkey',
        'lead_notes',
        'leads',
        ['lead_id'],
        ['id'],
        ondelete='CASCADE',
    )

    op.drop_constraint('uq_leads_id_tenant_id', 'leads', type_='unique')
