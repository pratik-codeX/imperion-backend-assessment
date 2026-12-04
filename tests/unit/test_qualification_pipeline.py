import json
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from app.config import Settings
from app.schemas.qualification import (
    MalformedLLMOutputError,
    PermanentLLMError,
    QualificationOutput,
    TransientLLMError,
    validate_llm_json,
)
from app.services.llm_client import (
    LLMClient,
    QualifyLeadInput,
    compute_backoff_delay,
    qualify_with_self_correction,
)


def _sample_input() -> QualifyLeadInput:
    return QualifyLeadInput(
        lead_id="lead-1",
        name="Alice",
        company="Acme",
        email="alice@acme.example",
        message="Need enterprise pricing",
        source_metadata={"utm": "docs"},
    )


def test_qualification_output_strict_validation() -> None:
    valid = QualificationOutput.model_validate(
        {
            "score": 85,
            "tier": "HOT",
            "intent_category": "enterprise_demo",
            "reasoning": "High intent buyer asking for pricing.",
        }
    )
    assert valid.score == 85
    assert valid.tier == "HOT"

    # Reject out of bounds, bool score, invalid tier, reasoning > 250, extra fields
    for bad_payload in (
        {"score": -1, "tier": "COLD", "intent_category": "x", "reasoning": "ok"},
        {"score": 101, "tier": "HOT", "intent_category": "x", "reasoning": "ok"},
        {"score": True, "tier": "HOT", "intent_category": "x", "reasoning": "ok"},
        {"score": "85", "tier": "HOT", "intent_category": "x", "reasoning": "ok"},
        {"score": 50, "tier": "URGENT", "intent_category": "x", "reasoning": "ok"},
        {"score": 50, "tier": "WARM", "intent_category": "", "reasoning": "ok"},
        {"score": 50, "tier": "WARM", "intent_category": "x", "reasoning": "r" * 251},
        {
            "score": 50,
            "tier": "WARM",
            "intent_category": "x",
            "reasoning": "ok",
            "extra_field": 1,
        },
    ):
        with pytest.raises(ValidationError):
            QualificationOutput.model_validate(bad_payload)


def test_validate_llm_json_rejects_malformed_json() -> None:
    with pytest.raises(MalformedLLMOutputError):
        validate_llm_json('{"score": 82, "tier": "HOT", "intent_category": "enterprise')

    with pytest.raises(MalformedLLMOutputError):
        validate_llm_json('["not", "an", "object"]')


@pytest.mark.asyncio
async def test_llm_client_error_classification() -> None:
    cfg = Settings(
        _env_file=None,
        MOCK_LLM_URL="http://mock-llm.local/qualify",
        OPENAI_API_KEY="",
    )
    client = LLMClient(cfg)

    for status_code in (429, 502, 503, 504):
        transport = httpx.MockTransport(
            lambda request, sc=status_code: httpx.Response(sc, json={"error": "upstream"})
        )
        async with httpx.AsyncClient(transport=transport) as http_client:
            with pytest.raises(TransientLLMError):
                await client.qualify_lead(_sample_input(), http_client=http_client)

    def _raise_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(_raise_timeout)) as http_client:
        with pytest.raises(TransientLLMError):
            await client.qualify_lead(_sample_input(), http_client=http_client)

    for bad_status in (400, 401, 422):
        transport = httpx.MockTransport(
            lambda request, sc=bad_status: httpx.Response(sc, json={"error": "bad"})
        )
        async with httpx.AsyncClient(transport=transport) as http_client:
            with pytest.raises(PermanentLLMError):
                await client.qualify_lead(_sample_input(), http_client=http_client)


@pytest.mark.asyncio
async def test_llm_client_openai_mode_and_self_correction_bound() -> None:
    captured_auth: list[str] = []
    calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        captured_auth.append(request.headers.get("authorization", ""))
        if calls <= 2:
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": '{"score": 200}'}}]},
            )
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "score": 72,
                                    "tier": "WARM",
                                    "intent_category": "evaluation",
                                    "reasoning": "Valid after two self-corrections.",
                                }
                            )
                        }
                    }
                ]
            },
        )

    cfg = Settings(
        _env_file=None,
        OPENAI_API_KEY="sk-test-env-key",
        OPENAI_BASE_URL="https://api.openai.local/v1",
        OPENAI_MODEL="gpt-4o-mini",
    )
    client = LLMClient(cfg)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        out, _, model_name, attempts = await qualify_with_self_correction(
            client,
            _sample_input(),
            max_self_corrections=2,
            correlation_id="corr-openai-1",
            http_client=http_client,
        )

    assert attempts == 3
    assert calls == 3
    assert out.score == 72
    assert out.tier == "WARM"
    assert model_name == "gpt-4o-mini"
    assert all(auth == "Bearer sk-test-env-key" for auth in captured_auth)


@pytest.mark.asyncio
async def test_llm_client_uses_injected_settings_openai_model() -> None:
    captured_models: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_models.append(body.get("model", ""))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "score": 81,
                                    "tier": "HOT",
                                    "intent_category": "enterprise_demo",
                                    "reasoning": "Custom model check.",
                                }
                            )
                        }
                    }
                ]
            },
        )

    custom_cfg = Settings(
        _env_file=None,
        OPENAI_API_KEY="sk-custom-key",
        OPENAI_BASE_URL="https://api.openai.local/v1",
        OPENAI_MODEL="gpt-4.1-mini",
    )
    client = LLMClient(custom_cfg)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        out, _, model_name = await client.qualify_lead(
            _sample_input(), http_client=http_client
        )

    assert out.score == 81
    assert captured_models == ["gpt-4.1-mini"]
    assert model_name == "gpt-4.1-mini"


@pytest.mark.asyncio
async def test_self_correction_stops_at_max_2_retries() -> None:
    calls = 0

    def _always_bad(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, text='{"score": 82, "tier": "HOT"')

    cfg = Settings(_env_file=None, MOCK_LLM_URL="http://mock-llm.local/qualify")
    client = LLMClient(cfg)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_always_bad)) as http_client:
        with pytest.raises(MalformedLLMOutputError):
            await qualify_with_self_correction(
                client,
                _sample_input(),
                max_self_corrections=2,
                http_client=http_client,
            )

    # 1 initial + max 2 self-correction retries = 3 calls
    assert calls == 3


def test_backoff_delay_increases_with_jitter() -> None:
    d0 = compute_backoff_delay(0, base_delay=2.0, max_delay=60.0)
    d2 = compute_backoff_delay(2, base_delay=2.0, max_delay=60.0)
    assert 1.0 <= d0 <= 2.0
    assert 4.0 <= d2 <= 8.0
