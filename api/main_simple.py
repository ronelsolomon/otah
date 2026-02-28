#!/usr/bin/env python3
"""
Simplified FastAPI application for the distributed AI messaging platform
"""
import uuid
from typing import Dict, Any, List

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel


class MessageRequest(BaseModel):
    user_id: str
    channel: str
    text: str


# Simple in-memory storage for messages
messages_storage: List[Dict[str, Any]] = []


app = FastAPI(
    title="Distributed AI Messaging Platform (Simple)",
    version="1.0.0"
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
            "timestamp": "2024-01-01T00:00:00Z"  # Simplified timestamp
        }
        
        # Store message in memory
        messages_storage.append(queue_message)
        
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


@app.get("/messages")
async def get_messages():
    """Get all stored messages"""
    return {"messages": messages_storage, "count": len(messages_storage)}


@app.get("/sessions/{session_id}")
async def get_session(session_id: str):
    """Get conversation history for a session"""
    return {"session_id": session_id, "messages": [], "note": "Session store integration pending"}


if __name__ == "__main__":
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        reload=False
    )
