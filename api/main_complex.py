"""
api/main.py
───────────
FastAPI application exposing:
  • POST /messages          – enqueue inbound message
  • GET  /messages/{id}/stream – SSE streaming response
  • GET  /sessions/{id}     – conversation history
  • POST /messages/{id}/retry – manual DLQ retry
  • GET  /health            – readiness probe
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from agents.message_agent import run_agent
from config.settings import get_settings
from services.broker import QUEUES, broker_lifespan, get_broker, MessageBroker
from services.llm_service import get_llm
from services.session_store import get_session_store, SessionStore
from config.settings import get_settings
logger = get_settings().getLogger(__name__)
settings = get_settings()


# ── Lifespan ──────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with broker_lifespan():
        yield
    llm = get_llm()
    await llm.close()


app = FastAPI(title="Distributed AI Messaging Platform", version="1.0.0", lifespan=lifespan)


# ── Request / Response models ─────────────────────────────────────────────────

class InboundMessage(BaseModel):
    user_id: str
    channel: str = Field(default="api", pattern="^(sms|imessage|api)$")
    text: str = Field(min_length=1, max_length=8_000)
    session_id: str | None = None


class MessageResponse(BaseModel):
    message_id: str
    session_id: str
    status: str


# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.post("/messages", response_model=MessageResponse, status_code=202)
async def receive_message(body: InboundMessage):
    """
    Enqueue an inbound message for async agent processing.
    """
    session_id = body.session_id or str(uuid.uuid4())
    broker = await get_broker()
    mid = await broker.publish(
        routing_key=QUEUES["inbound"]["routing_key"],
        payload={
            "user_id": body.user_id,
            "session_id": session_id,
            "channel": body.channel,
            "text": body.text,
        },
    )
    return MessageResponse(message_id=mid, session_id=session_id, status="queued")


@app.get("/messages/{session_id}/stream")
async def stream_response(session_id: str, text: str, channel: str = "api"):
    """
    Process a message inline and stream tokens via SSE.
    """
    store = await get_session_store()
    llm = get_llm()
    history = await store.get_history(session_id, last_n=10)

    lc_messages = [{"role": m["role"], "content": m["content"]} for m in history]
    lc_messages.append({"role": "user", "content": text})

    async def token_generator() -> AsyncGenerator[str, None]:
        await store.append_message(session_id, "user", text)
        full = []
        async for token in llm.stream_chat(
            lc_messages,
            system=f"You are a helpful assistant via {channel}. Be concise.",
        ):
            full.append(token)
            yield f"data: {json.dumps({'token': token})}\n\n"
        await store.append_message(session_id, "assistant", "".join(full))
        yield "data: [DONE]\n\n"

    return StreamingResponse(
        token_generator(),
        media_type="text/event-stream",
        headers={"X-Session-ID": session_id},
    )


@app.get("/sessions/{session_id}")
async def get_session(session_id: str, limit: int = 20):
    store = await get_session_store()
    history = await store.get_history(session_id, last_n=limit)
    meta = await store.get_meta(session_id)
    return {"session_id": session_id, "history": history, "meta": meta}


@app.delete("/sessions/{session_id}")
async def clear_session(session_id: str):
    store = await get_session_store()
    await store.clear_history(session_id)
    return {"status": "cleared"}


@app.post("/messages/{message_id}/retry")
async def retry_message(message_id: str, queue: str = "inbound"):
    """
    Manually re-queue a message (e.g. after diagnosing a DLQ incident).
    """
    broker = await get_broker()
    new_id = await broker.publish(
        routing_key=QUEUES.get(queue, {}).get("routing_key", queue),
        payload={"original_message_id": message_id, "manual_retry": True},
        message_id=str(uuid.uuid4()),  # new ID bypasses idempotency guard
    )
    return {"status": "re-queued", "new_message_id": new_id}


@app.get("/health")
async def health():
    return {"status": "ok", "version": "1.0.0"}
