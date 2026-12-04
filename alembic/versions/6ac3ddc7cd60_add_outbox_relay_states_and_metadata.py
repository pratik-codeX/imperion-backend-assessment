"""add outbox relay states and metadata

Revision ID: 6ac3ddc7cd60
Revises: 6e701a49dd0b
Create Date: 2026-12-04 23:04:22.789294

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '6ac3ddc7cd60'
down_revision: Union[str, Sequence[str], None] = '6e701a49dd0b'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column('outbox_events', sa.Column('event_type', sa.String(length=64), server_default='CRM_DELIVERY', nullable=False))
    op.add_column('outbox_events', sa.Column('celery_task_id', sa.String(length=128), nullable=True))
    op.add_column('outbox_events', sa.Column('published_at', sa.DateTime(timezone=True), nullable=True))

    op.execute(
        "UPDATE outbox_events SET event_type = 'LEAD_QUALIFICATION_REQUESTED' "
        "WHERE delivery_id LIKE 'qualify:%'"
    )

    op.drop_constraint('ck_outbox_events_status', 'outbox_events', type_='check')
    op.create_check_constraint(
        'ck_outbox_events_status',
        'outbox_events',
        "status IN ('DISPATCH_PENDING', 'ENQUEUED', 'DISPATCHED', 'DISPATCH_FAILED')",
    )
    op.create_check_constraint(
        'ck_outbox_events_event_type',
        'outbox_events',
        "event_type IN ('LEAD_QUALIFICATION_REQUESTED', 'CRM_DELIVERY')",
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_constraint('ck_outbox_events_event_type', 'outbox_events', type_='check')
    op.drop_constraint('ck_outbox_events_status', 'outbox_events', type_='check')
    op.execute(
        "UPDATE outbox_events SET status = 'DISPATCH_PENDING' WHERE status = 'ENQUEUED'"
    )
    op.create_check_constraint(
        'ck_outbox_events_status',
        'outbox_events',
        "status IN ('DISPATCH_PENDING', 'DISPATCHED', 'DISPATCH_FAILED')",
    )

    op.drop_column('outbox_events', 'published_at')
    op.drop_column('outbox_events', 'celery_task_id')
    op.drop_column('outbox_events', 'event_type')
