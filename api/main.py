#!/usr/bin/env python3
"""
FastAPI application for the distributed AI messaging platform
"""
import asyncio
import uuid
from contextlib import asynccontextmanager
from typing import Dict, Any

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from config.settings import get_settings


class MessageRequest(BaseModel):
    user_id: str
    channel: str
    text: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    settings = get_settings()
    app.state.settings = settings
    yield
    # Shutdown


app = FastAPI(
    title="Distributed AI Messaging Platform",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health():
    return {"status": "ok", "version": "1.0.0"}


@app.post("/messages")
async def create_message(message: MessageRequest):
    """Create a new message and enqueue it for processing"""
    try:
        # Generate unique message ID
        message_id = str(uuid.uuid4())
        
        # Prepare message for queue
        queue_message = {
            "message_id": message_id,
            "user_id": message.user_id,
            "channel": message.channel,
            "text": message.text,
            "timestamp": asyncio.get_event_loop().time()
        }
        
        # For now, just return success (broker integration later)
        return {
            "message_id": message_id,
            "status": "queued",
            "user_id": message.user_id,
            "channel": message.channel,
            "note": "Broker integration pending"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/sessions/{session_id}")
async def get_session(session_id: str):
    """Get conversation history for a session"""
    return {"session_id": session_id, "messages": [], "note": "Session store integration pending"}


if __name__ == "__main__":
    settings = get_settings()
    uvicorn.run(
        "api.main_simple:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=True
    )
