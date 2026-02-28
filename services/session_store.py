"""
services/session_store.py
─────────────────────────
Durable conversation state via Redis.
Supports:
  • append / get full history
  • checkpoint (LangGraph state snapshot)
  • TTL auto-renewal on activity
"""
from __future__ import annotations

import json
import logging
from typing import Any

from redis.asyncio import Redis

from config.settings import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class SessionStore:
    def __init__(self, redis: Redis):
        self._r = redis

    # ── helpers ───────────────────────────────────────────────────────────────

    def _hist_key(self, session_id: str) -> str:
        return f"session:{session_id}:history"

    def _state_key(self, session_id: str) -> str:
        return f"session:{session_id}:state"

    def _meta_key(self, session_id: str) -> str:
        return f"session:{session_id}:meta"

    # ── message history ───────────────────────────────────────────────────────

    async def append_message(
        self,
        session_id: str,
        role: str,
        content: str,
        extra: dict[str, Any] | None = None,
    ) -> None:
        record = json.dumps({"role": role, "content": content, **(extra or {})})
        pipe = self._r.pipeline()
        pipe.rpush(self._hist_key(session_id), record)
        pipe.expire(self._hist_key(session_id), settings.session_ttl)
        await pipe.execute()

    async def get_history(
        self, session_id: str, last_n: int = 20
    ) -> list[dict[str, Any]]:
        raw = await self._r.lrange(self._hist_key(session_id), -last_n, -1)
        return [json.loads(r) for r in raw]

    async def clear_history(self, session_id: str) -> None:
        await self._r.delete(self._hist_key(session_id))

    # ── agent state checkpoints ───────────────────────────────────────────────

    async def save_checkpoint(self, session_id: str, state: dict[str, Any]) -> None:
        await self._r.set(
            self._state_key(session_id),
            json.dumps(state),
            ex=settings.session_ttl,
        )

    async def load_checkpoint(self, session_id: str) -> dict[str, Any] | None:
        raw = await self._r.get(self._state_key(session_id))
        return json.loads(raw) if raw else None

    # ── session metadata ──────────────────────────────────────────────────────

    async def set_meta(self, session_id: str, data: dict[str, Any]) -> None:
        await self._r.hset(self._meta_key(session_id), mapping={k: json.dumps(v) for k, v in data.items()})
        await self._r.expire(self._meta_key(session_id), settings.session_ttl)

    async def get_meta(self, session_id: str) -> dict[str, Any]:
        raw = await self._r.hgetall(self._meta_key(session_id))
        return {k: json.loads(v) for k, v in raw.items()}


# ── factory ───────────────────────────────────────────────────────────────────

_store: SessionStore | None = None


async def get_session_store() -> SessionStore:
    global _store
    if _store is None:
        r = Redis.from_url(settings.redis_url, decode_responses=True)
        _store = SessionStore(r)
    return _store