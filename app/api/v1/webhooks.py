import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database import get_session_factory
from app.schemas.webhook import LeadWebhookPayload, LeadWebhookResponse
from app.services.webhook_ingestion import authenticate_webhook_tenant, ingest_webhook_lead

router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])


@router.post(
    "/{tenant_slug}/leads",
    response_model=LeadWebhookResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def receive_lead_webhook(
    tenant_slug: str,
    request: Request,
    response: Response,
    x_imperion_signature: str | None = Header(default=None, alias="X-Imperion-Signature"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> LeadWebhookResponse:
    """Authenticate, validate, and idempotently ingest a tenant lead webhook."""
    raw_body = await request.body()

    tenant = await authenticate_webhook_tenant(
        tenant_slug=tenant_slug,
        raw_body=raw_body,
        signature_header=x_imperion_signature,
        session_factory=session_factory,
    )

    normalized_idempotency_key = (
        x_idempotency_key.strip() if x_idempotency_key is not None else None
    )
    if normalized_idempotency_key == "":
        normalized_idempotency_key = None
    if normalized_idempotency_key is not None and len(normalized_idempotency_key) > 255:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=[
                {
                    "loc": ["header", "X-Idempotency-Key"],
                    "msg": "Header value must be at most 255 characters",
                    "type": "string_too_long",
                }
            ],
        )

    normalized_correlation_id = (x_correlation_id or "").strip()
    if len(normalized_correlation_id) > 128:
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

    try:
        payload = LeadWebhookPayload.model_validate_json(raw_body)
    except ValidationError as exc:
        sanitized_errors = [
            {"loc": err.get("loc", ()), "msg": err.get("msg", "Invalid value"), "type": err.get("type", "")}
            for err in exc.errors(include_input=False)
        ]
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=sanitized_errors,
        ) from exc

    correlation_id = normalized_correlation_id or str(uuid.uuid4())

    result = await ingest_webhook_lead(
        tenant=tenant,
        payload=payload,
        idempotency_key=normalized_idempotency_key,
        correlation_id=correlation_id,
        session_factory=session_factory,
    )

    response.status_code = (
        status.HTTP_200_OK if result.duplicate else status.HTTP_202_ACCEPTED
    )
    return LeadWebhookResponse(
        lead_id=result.lead_id,
        external_lead_id=result.external_lead_id,
        status=result.status,
        duplicate=result.duplicate,
        enqueue_intent_created=result.enqueue_intent_created,
        correlation_id=result.correlation_id,
    )
