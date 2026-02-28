"""
workers/agent_worker.py
───────────────────────
Async worker that consumes the 'inbound' queue, runs the LangGraph
agent pipeline, and publishes results to 'outbound'.
"""
from __future__ import annotations

import asyncio
import logging
import signal
import sys
from typing import Any

from agents.message_agent import run_agent
from services.broker import QUEUES, get_broker
from services.session_store import get_session_store

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
)
logger = logging.getLogger("agent_worker")


async def handle_inbound(payload: dict[str, Any]) -> None:
    session_id = payload["session_id"]
    user_id = payload["user_id"]
    channel = payload.get("channel", "api")
    text = payload["text"]

    logger.info("Processing session=%s user=%s channel=%s", session_id, user_id, channel)
    store = await get_session_store()
    final_state = await run_agent(session_id, user_id, channel, text, store)

    # Forward response to outbound delivery queue
    broker = await get_broker()
    await broker.publish(
        routing_key=QUEUES["outbound"]["routing_key"],
        payload={
            "session_id": session_id,
            "user_id": user_id,
            "channel": channel,
            "response_text": final_state.get("response_text", ""),
            "delivery_status": final_state.get("delivery_status"),
            "intent": final_state.get("intent"),
            "sentiment": final_state.get("sentiment"),
        },
    )
    logger.info("Done session=%s intent=%s", session_id, final_state.get("intent"))


async def main():
    logger.info("Agent worker starting …")
    broker = await get_broker()

    # Graceful shutdown
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown()))

    await broker.consume("inbound", handle_inbound)


async def shutdown():
    logger.info("Shutting down agent worker")
    sys.exit(0)


if __name__ == "__main__":
    asyncio.run(main())