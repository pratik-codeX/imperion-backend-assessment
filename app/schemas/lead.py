from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel


class QualificationSummary(BaseModel):
    score: int
    tier: str
    intent_category: str
    reasoning: str
    model_name: str
    created_at: datetime


class DeliverySummary(BaseModel):
    outbox_id: UUID
    delivery_id: str
    status: str
    attempts: int
    max_attempts: int
    last_http_status: int | None = None
    last_error: str | None = None
    dispatched_at: datetime | None = None
    updated_at: datetime


class LeadDetailResponse(BaseModel):
    id: UUID
    tenant_id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    message: str
    source_metadata: dict[str, Any]
    correlation_id: str | None = None
    status: str
    failure_diagnostics: dict[str, Any] | None = None
    failed_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    qualification: QualificationSummary | None = None
    delivery: DeliverySummary | None = None


class LeadListResponse(BaseModel):
    items: list[LeadDetailResponse]
    total: int
    limit: int
    offset: int


class ReplayResponse(BaseModel):
    lead_id: UUID
    outbox_id: UUID
    delivery_id: str
    status: str
    correlation_id: str
