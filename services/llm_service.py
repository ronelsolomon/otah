"""
services/llm_service.py
───────────────────────
Ollama LLM wrapper providing:
  • Primary / fallback model chain
  • Streaming token generator
  • Structured JSON output with Pydantic validation
  • Input/output guardrails (length, content)
  • Retry with back-off on transient errors
"""
from __future__ import annotations

import json
import logging
import re
from typing import Any, AsyncGenerator, Type, TypeVar

import httpx
from pydantic import BaseModel, ValidationError
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from config.settings import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

T = TypeVar("T", bound=BaseModel)

# ── guardrail config ──────────────────────────────────────────────────────────
MAX_INPUT_CHARS = 8_000
MAX_OUTPUT_TOKENS = 2_048
BLOCKED_PATTERNS = [
    re.compile(p, re.IGNORECASE)
    for p in [
        r"\bignore\s+previous\s+instructions?\b",
        r"\bsystem\s+prompt\b",
    ]
]


class GuardrailError(ValueError):
    pass


class LLMService:
    def __init__(self):
        self._client = httpx.AsyncClient(
            base_url=settings.ollama_base_url,
            timeout=httpx.Timeout(settings.model_timeout),
        )

    async def close(self):
        await self._client.aclose()

    # ── guardrails ────────────────────────────────────────────────────────────

    def _check_input(self, text: str) -> None:
        if len(text) > MAX_INPUT_CHARS:
            raise GuardrailError(f"Input exceeds {MAX_INPUT_CHARS} chars")
        for pat in BLOCKED_PATTERNS:
            if pat.search(text):
                raise GuardrailError(f"Blocked pattern detected: {pat.pattern}")

    # ── streaming chat ────────────────────────────────────────────────────────

    async def stream_chat(
        self,
        messages: list[dict[str, str]],
        system: str | None = None,
        model: str | None = None,
    ) -> AsyncGenerator[str, None]:
        full_input = " ".join(m["content"] for m in messages)
        self._check_input(full_input)

        models_to_try = [model or settings.primary_model, settings.fallback_model]

        for attempt_model in models_to_try:
            try:
                async for token in self._stream_ollama(messages, system, attempt_model):
                    yield token
                return
            except (httpx.HTTPError, httpx.ConnectError) as exc:
                logger.warning("Model %s failed: %s – trying fallback", attempt_model, exc)

        raise RuntimeError("All LLM models failed")

    async def _stream_ollama(
        self,
        messages: list[dict],
        system: str | None,
        model: str,
    ) -> AsyncGenerator[str, None]:
        payload: dict[str, Any] = {
            "model": model,
            "messages": messages,
            "stream": True,
            "options": {"num_predict": MAX_OUTPUT_TOKENS},
        }
        if system:
            payload["system"] = system

        async with self._client.stream("POST", "/api/chat", json=payload) as resp:
            resp.raise_for_status()
            async for line in resp.aiter_lines():
                if line:
                    data = json.loads(line)
                    token = data.get("message", {}).get("content", "")
                    if token:
                        yield token
                    if data.get("done"):
                        break

    # ── non-streaming (full response) ─────────────────────────────────────────

    async def chat(
        self,
        messages: list[dict[str, str]],
        system: str | None = None,
        model: str | None = None,
    ) -> str:
        chunks: list[str] = []
        async for token in self.stream_chat(messages, system, model):
            chunks.append(token)
        return "".join(chunks)

    # ── structured output ─────────────────────────────────────────────────────

    async def structured_output(
        self,
        messages: list[dict[str, str]],
        schema: Type[T],
        system: str | None = None,
        max_attempts: int = 3,
    ) -> T:
        schema_str = schema.model_json_schema()
        json_system = (
            f"{system}\n\n" if system else ""
        ) + (
            f"Respond ONLY with valid JSON matching this schema: {json.dumps(schema_str)}"
        )

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(max_attempts),
            wait=wait_exponential(min=1, max=5),
            retry=retry_if_exception_type((ValidationError, json.JSONDecodeError)),
        ):
            with attempt:
                raw = await self.chat(messages, system=json_system)
                # Strip markdown fences if model wraps output
                clean = re.sub(r"^```(?:json)?\s*|```$", "", raw.strip(), flags=re.MULTILINE).strip()
                parsed = json.loads(clean)
                return schema.model_validate(parsed)

        raise RuntimeError("Structured output failed after retries")


# ── singleton ─────────────────────────────────────────────────────────────────
_llm: LLMService | None = None


def get_llm() -> LLMService:
    global _llm
    if _llm is None:
        _llm = LLMService()
    return _llm