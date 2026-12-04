import json
import logging
import random
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import httpx

from app.config import Settings, settings
from app.schemas.qualification import (
    MalformedLLMOutputError,
    PermanentLLMError,
    QualificationOutput,
    TransientLLMError,
    validate_llm_json,
)

logger = logging.getLogger(__name__)

_TRANSIENT_STATUS_CODES = frozenset({429, 502, 503, 504})


@dataclass(frozen=True)
class QualifyLeadInput:
    lead_id: UUID | str
    name: str
    company: str
    email: str
    message: str
    source_metadata: dict[str, Any]


def compute_backoff_delay(
    attempt: int,
    *,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
) -> float:
    """Compute bounded exponential backoff with equal jitter."""
    exp_delay = min(max_delay, base_delay * (2 ** max(0, attempt)))
    return (exp_delay / 2.0) + random.uniform(0.0, exp_delay / 2.0)


class LLMClient:
    """Configurable LLM qualification adapter supporting local mock and OpenAI-compatible APIs."""

    def __init__(self, app_settings: Settings | None = None) -> None:
        self.settings = app_settings or settings

    @property
    def uses_real_llm(self) -> bool:
        return bool((self.settings.OPENAI_API_KEY or "").strip())

    @property
    def model_name(self) -> str:
        return self.settings.OPENAI_MODEL if self.uses_real_llm else "mock-llm"

    async def qualify_lead(
        self,
        lead_input: QualifyLeadInput,
        *,
        correction_feedback: str | None = None,
        correlation_id: str | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> tuple[QualificationOutput, dict[str, Any], str]:
        """Call configured LLM endpoint once and strictly validate the response."""
        if not lead_input.email.strip():
            raise PermanentLLMError("Lead email is required for qualification")

        headers: dict[str, str] = {"Content-Type": "application/json"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id

        if self.uses_real_llm:
            url = f"{self.settings.OPENAI_BASE_URL.rstrip('/')}/chat/completions"
            headers["Authorization"] = f"Bearer {(self.settings.OPENAI_API_KEY or '').strip()}"
            request_body = self._build_openai_payload(
                lead_input, correction_feedback=correction_feedback
            )
        else:
            url = self.settings.MOCK_LLM_URL
            request_body = {
                "lead_id": str(lead_input.lead_id),
                "name": lead_input.name,
                "company": lead_input.company,
                "email": lead_input.email,
                "message": lead_input.message,
                "source_metadata": lead_input.source_metadata,
            }
            if correction_feedback:
                request_body["correction_feedback"] = correction_feedback

        timeout = httpx.Timeout(self.settings.LLM_HTTP_TIMEOUT_SECONDS)

        try:
            if http_client is not None:
                response = await http_client.post(
                    url, json=request_body, headers=headers, timeout=timeout
                )
            else:
                async with httpx.AsyncClient(timeout=timeout) as client:
                    response = await client.post(
                        url, json=request_body, headers=headers
                    )
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            raise TransientLLMError(f"LLM network/timeout error: {type(exc).__name__}") from exc

        if response.status_code in _TRANSIENT_STATUS_CODES or response.status_code >= 500:
            raise TransientLLMError(
                f"LLM transient upstream status HTTP {response.status_code}"
            )
        if 400 <= response.status_code < 500:
            raise PermanentLLMError(
                f"LLM rejected request with HTTP {response.status_code}"
            )

        raw_text = response.text
        if self.uses_real_llm:
            raw_text = self._extract_openai_content(raw_text)

        validated, raw_parsed = validate_llm_json(raw_text)
        return validated, raw_parsed, self.model_name

    def _build_openai_payload(
        self,
        lead_input: QualifyLeadInput,
        *,
        correction_feedback: str | None = None,
    ) -> dict[str, Any]:
        system_prompt = (
            "You are a B2B lead qualification engine. Respond ONLY with a valid JSON object "
            "containing exact keys: score (integer 0-100), tier (HOT|WARM|COLD), "
            "intent_category (short string), and reasoning (string <= 250 chars)."
        )
        user_payload = {
            "name": lead_input.name,
            "company": lead_input.company,
            "email": lead_input.email,
            "message": lead_input.message,
            "source_metadata": lead_input.source_metadata,
        }
        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ]
        if correction_feedback:
            messages.append(
                {
                    "role": "user",
                    "content": (
                        f"Your previous response failed strict schema validation ({correction_feedback}). "
                        "Return corrected valid JSON only."
                    ),
                }
            )
        return {
            "model": self.settings.OPENAI_MODEL,
            "temperature": 0,
            "response_format": {"type": "json_object"},
            "messages": messages,
        }

    @staticmethod
    def _extract_openai_content(raw_response_text: str) -> str:
        try:
            envelope = json.loads(raw_response_text)
            content = envelope["choices"][0]["message"]["content"]
            if not isinstance(content, str):
                raise ValueError("Assistant content is not a string")
            return content
        except (json.JSONDecodeError, KeyError, IndexError, TypeError, ValueError) as exc:
            raise MalformedLLMOutputError(
                f"Malformed OpenAI completion envelope: {exc}",
                raw_snippet=raw_response_text,
            ) from exc


async def qualify_with_self_correction(
    llm_client: LLMClient,
    lead_input: QualifyLeadInput,
    *,
    max_self_corrections: int = 2,
    correlation_id: str | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> tuple[QualificationOutput, dict[str, Any], str, int]:
    """Call LLM and run up to max_self_corrections retries on malformed JSON/schema errors."""
    feedback: str | None = None
    total_attempts = 1 + max(0, max_self_corrections)

    for attempt_num in range(1, total_attempts + 1):
        try:
            validated, raw_parsed, model_name = await llm_client.qualify_lead(
                lead_input,
                correction_feedback=feedback,
                correlation_id=correlation_id,
                http_client=http_client,
            )
            return validated, raw_parsed, model_name, attempt_num
        except MalformedLLMOutputError as exc:
            feedback = str(exc)
            logger.warning(
                "llm.malformed_output attempt=%d max_attempts=%d correlation_id=%s",
                attempt_num,
                total_attempts,
                correlation_id or "",
            )
            if attempt_num >= total_attempts:
                raise

    raise AssertionError("Unreachable")
