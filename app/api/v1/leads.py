import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from app.api.deps import get_authenticated_tenant
from app.database import get_session_factory, tenant_transaction
from app.models import Lead, OutboxEvent, QualificationResult, Tenant
from app.schemas.lead import (
    DeliverySummary,
    LeadDetailResponse,
    LeadListResponse,
    QualificationSummary,
    ReplayResponse,
)
from app.services.crm_dispatcher import replay_failed_crm_delivery

router = APIRouter(prefix="/v1/leads", tags=["leads"])


def _to_lead_detail(lead: Lead) -> LeadDetailResponse:
    qual = None
    if lead.qualification_result is not None:
        qr = lead.qualification_result
        qual = QualificationSummary(
            score=qr.score,
            tier=qr.tier,
            intent_category=qr.intent_category,
            reasoning=qr.reasoning,
            model_name=qr.model_name,
            created_at=qr.created_at,
        )

    crm_events = [e for e in (lead.outbox_events or []) if e.event_type == "CRM_DELIVERY"]
    delivery = None
    if crm_events:
        latest = max(crm_events, key=lambda e: e.updated_at)
        delivery = DeliverySummary(
            outbox_id=latest.id,
            delivery_id=latest.delivery_id,
            status=latest.status,
            attempts=latest.attempts,
            max_attempts=latest.max_attempts,
            last_http_status=latest.last_http_status,
            last_error=latest.last_error,
            dispatched_at=latest.dispatched_at,
            updated_at=latest.updated_at,
        )

    return LeadDetailResponse(
        id=lead.id,
        tenant_id=lead.tenant_id,
        external_lead_id=lead.external_lead_id,
        name=lead.name,
        company=lead.company,
        email=lead.email,
        message=lead.message,
        source_metadata=lead.source_metadata,
        correlation_id=lead.correlation_id,
        status=lead.status,
        failure_diagnostics=lead.failure_diagnostics,
        failed_at=lead.failed_at,
        created_at=lead.created_at,
        updated_at=lead.updated_at,
        qualification=qual,
        delivery=delivery,
    )


@router.get("", response_model=LeadListResponse)
async def list_leads(
    status_filter: str | None = Query(default=None, alias="status"),
    tier_filter: str | None = Query(default=None, alias="tier"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    tenant: Tenant = Depends(get_authenticated_tenant),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> LeadListResponse:
    """List paginated leads for the authenticated tenant under PostgreSQL RLS."""
    async with tenant_transaction(tenant.id, session_factory) as session:
        base_stmt = select(Lead)
        count_stmt = select(func.count(Lead.id))

        if status_filter:
            base_stmt = base_stmt.where(Lead.status == status_filter)
            count_stmt = count_stmt.where(Lead.status == status_filter)
        if tier_filter:
            base_stmt = base_stmt.join(
                QualificationResult, QualificationResult.lead_id == Lead.id
            ).where(QualificationResult.tier == tier_filter)
            count_stmt = count_stmt.join(
                QualificationResult, QualificationResult.lead_id == Lead.id
            ).where(QualificationResult.tier == tier_filter)

        total = int((await session.execute(count_stmt)).scalar_one())
        rows = (
            await session.execute(
                base_stmt.options(
                    selectinload(Lead.qualification_result),
                    selectinload(Lead.outbox_events),
                )
                .order_by(Lead.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
        ).scalars().all()

    return LeadListResponse(
        items=[_to_lead_detail(row) for row in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{lead_id}", response_model=LeadDetailResponse)
async def get_lead(
    lead_id: uuid.UUID,
    tenant: Tenant = Depends(get_authenticated_tenant),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> LeadDetailResponse:
    """Fetch a single lead only when owned by the authenticated tenant (404 otherwise)."""
    async with tenant_transaction(tenant.id, session_factory) as session:
        lead = (
            await session.execute(
                select(Lead)
                .options(
                    selectinload(Lead.qualification_result),
                    selectinload(Lead.outbox_events),
                )
                .where(Lead.id == lead_id)
            )
        ).scalar_one_or_none()

    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Lead not found",
        )
    return _to_lead_detail(lead)


@router.post("/{lead_id}/replay", response_model=ReplayResponse)
async def replay_lead_delivery(
    lead_id: uuid.UUID,
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    tenant: Tenant = Depends(get_authenticated_tenant),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> ReplayResponse:
    """Re-trigger downstream CRM delivery for a failed delivery owned by this tenant."""
    raw_corr = (x_correlation_id or "").strip()
    if len(raw_corr) > 128:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=[
                {
                    "loc": ["header", "X-Correlation-ID"],
                    "msg": "Header value must be at most 128 characters",
                    "type": "string_too_long",
                }
            ],
        )
    correlation_id = raw_corr or str(uuid.uuid4())

    # Verify lead belongs to authenticated tenant (RLS returns None -> 404 on cross-tenant)
    async with tenant_transaction(tenant.id, session_factory) as session:
        lead = (
            await session.execute(select(Lead).where(Lead.id == lead_id))
        ).scalar_one_or_none()
        if lead is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Lead not found",
            )
        crm_outbox = (
            await session.execute(
                select(OutboxEvent).where(
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM_DELIVERY",
                )
            )
        ).scalar_one_or_none()

    if crm_outbox is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Lead has no CRM delivery outbox event to replay",
        )
    if crm_outbox.status != "DISPATCH_FAILED":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"CRM delivery is in state {crm_outbox.status} and cannot be replayed",
        )

    replayed = await replay_failed_crm_delivery(
        lead_id=lead_id,
        tenant_id=tenant.id,
        correlation_id=correlation_id,
        session_factory=session_factory,
    )
    if replayed is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Lead not found",
        )

    return ReplayResponse(
        lead_id=lead_id,
        outbox_id=replayed.id,
        delivery_id=replayed.delivery_id,
        status=replayed.status,
        correlation_id=correlation_id,
    )
