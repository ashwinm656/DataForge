"""LLM narrative helper with a deterministic fallback.

Optional: set LLM_API_KEY (and optionally LLM_BASE_URL / LLM_MODEL) to use any
OpenAI-compatible chat-completions endpoint. Without a key — the default — every
caller uses its deterministic fallback, so the platform is fully functional offline.
Model calls never run inside background loops; they are user-triggered only.
"""

from __future__ import annotations

import logging
import os
from typing import AsyncIterator

import httpx

logger = logging.getLogger(__name__)

MODEL_PROVIDER = "openai-compatible"
MODEL_NAME = os.environ.get("LLM_MODEL", "gpt-4o-mini")
BASE_URL = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")


def _key() -> str | None:
    return os.environ.get("LLM_API_KEY") or None


def llm_available() -> bool:
    return _key() is not None


async def complete(system: str, prompt: str, max_tokens: int = 1500) -> str | None:
    """One-shot completion; returns None (never raises) when no LLM is configured or it fails.
    Callers own the deterministic fallback."""
    key = _key()
    if not key:
        return None
    try:
        async with httpx.AsyncClient(timeout=90) as client:
            resp = await client.post(
                f"{BASE_URL}/chat/completions",
                headers={"Authorization": f"Bearer {key}"},
                json={"model": MODEL_NAME, "max_tokens": max_tokens,
                      "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}]})
            resp.raise_for_status()
            text = (resp.json()["choices"][0]["message"]["content"] or "").strip()
            return text or None
    except Exception as exc:
        logger.warning("LLM completion failed: %s", str(exc)[:200])
        return None


async def stream_narrative(system: str, prompt: str, fallback: str, max_tokens: int = 900) -> AsyncIterator[str]:
    """Yield the narrative (one chunk); on any failure or without a key, the deterministic fallback."""
    text = await complete(system, prompt, max_tokens)
    yield text or fallback


async def narrative(system: str, prompt: str, fallback: str, max_tokens: int = 700) -> str:
    """One-shot narrative for persisted summaries (agent runs, reports)."""
    return (await complete(system, prompt, max_tokens)) or fallback
