import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError, field_validator


class QualificationOutput(BaseModel):
    """Strictly validated structured LLM qualification output."""

    model_config = ConfigDict(extra="forbid")

    score: StrictInt = Field(..., ge=0, le=100)
    tier: Literal["HOT", "WARM", "COLD"]
    intent_category: str = Field(..., min_length=1, max_length=128)
    reasoning: str = Field(..., min_length=1, max_length=250)

    @field_validator("score", mode="before")
    @classmethod
    def _reject_bool_score(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("score must be an integer, not boolean")
        return value

    @field_validator("intent_category", "reasoning", mode="before")
    @classmethod
    def _strip_text(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip()
        return value


class LLMError(Exception):
    """Base exception for LLM qualification failures."""


class TransientLLMError(LLMError):
    """Retryable upstream failure (429, 502, 503, 504, timeout, network error)."""


class MalformedLLMOutputError(LLMError):
    """LLM returned invalid JSON or schema-violating data despite HTTP 200."""

    def __init__(self, message: str, *, raw_snippet: str = "") -> None:
        super().__init__(message)
        self.raw_snippet = raw_snippet[:300]


class PermanentLLMError(LLMError):
    """Non-retryable client/payload error (4xx except 429, or missing required input)."""


def validate_llm_json(raw_text: str) -> tuple[QualificationOutput, dict[str, Any]]:
    """Parse raw LLM text and strictly validate against QualificationOutput.

    Never trusts HTTP 200 without full JSON parsing and Pydantic schema validation.
    """
    try:
        parsed = json.loads(raw_text)
    except (json.JSONDecodeError, TypeError) as exc:
        raise MalformedLLMOutputError(
            f"Malformed JSON from LLM: {exc}",
            raw_snippet=raw_text or "",
        ) from exc

    if not isinstance(parsed, dict):
        raise MalformedLLMOutputError(
            "LLM JSON payload must be an object",
            raw_snippet=raw_text,
        )

    try:
        validated = QualificationOutput.model_validate(parsed)
    except ValidationError as exc:
        raise MalformedLLMOutputError(
            f"Schema validation failed: {exc.errors(include_input=False)}",
            raw_snippet=raw_text,
        ) from exc

    return validated, parsed
