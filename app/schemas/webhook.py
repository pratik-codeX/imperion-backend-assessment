from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class LeadWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    external_lead_id: str = Field(..., min_length=1, max_length=255)
    name: str = Field(default="", max_length=255)
    company: str = Field(default="", max_length=255)
    email: str = Field(..., min_length=3, max_length=255)
    message: str = Field(default="")
    source_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", "name", "company", "email", "message", mode="before")
    @classmethod
    def _strip_strings(cls, value: Any) -> Any:
        if value is None:
            return ""
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("external_lead_id")
    @classmethod
    def _validate_external_lead_id(cls, value: str) -> str:
        if not value:
            raise ValueError("external_lead_id must not be empty")
        return value

    @field_validator("email")
    @classmethod
    def _validate_email(cls, value: str) -> str:
        if not value or "@" not in value or any(ch.isspace() for ch in value):
            raise ValueError("email must be a valid email address")
        local, _, domain = value.partition("@")
        if not local or "." not in domain:
            raise ValueError("email must be a valid email address")
        return value

    def canonical_dict(self) -> dict[str, Any]:
        """Return deterministic dictionary for idempotency payload hashing."""
        return {
            "external_lead_id": self.external_lead_id,
            "name": self.name,
            "company": self.company,
            "email": self.email,
            "message": self.message,
            "source_metadata": self.source_metadata,
        }


class LeadWebhookResponse(BaseModel):
    lead_id: UUID
    external_lead_id: str
    status: str
    duplicate: bool
    enqueue_intent_created: bool
    correlation_id: str
