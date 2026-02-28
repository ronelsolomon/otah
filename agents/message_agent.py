"""
agents/message_agent.py
───────────────────────
LangGraph-powered stateful message-processing agent.

Graph topology:
  ingest → classify → [route] → (respond | escalate | schedule) → validate → deliver

State is persisted in Redis between nodes so the graph is resumable.
"""
from __future__ import annotations

import logging
from typing import Annotated, Literal, TypedDict

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_ollama import ChatOllama
from langgraph.graph import END, StateGraph
from langgraph.graph.message import add_messages
from pydantic import BaseModel, Field

from config.settings import get_settings
from services.llm_service import get_llm
from services.session_store import SessionStore

logger = logging.getLogger(__name__)
settings = get_settings()


# ── State schema ──────────────────────────────────────────────────────────────

class MessageState(TypedDict):
    session_id: str
    user_id: str
    channel: str                          # "sms" | "imessage" | "api"
    raw_text: str
    messages: Annotated[list, add_messages]
    intent: str | None
    sentiment: str | None
    response_text: str | None
    delivery_status: str | None
    error: str | None
    retry_count: int


# ── Pydantic schemas for structured output ────────────────────────────────────

class ClassifyResult(BaseModel):
    intent: Literal["question", "complaint", "order", "chit_chat", "escalate", "schedule"]
    sentiment: Literal["positive", "neutral", "negative"]
    confidence: float = Field(ge=0.0, le=1.0)
    summary: str


class ValidateResult(BaseModel):
    safe: bool
    issues: list[str]
    revised_text: str | None = None


# ── Node implementations ──────────────────────────────────────────────────────

async def ingest_node(state: MessageState) -> MessageState:
    """Normalise and log the incoming message."""
    logger.info("Ingest session=%s channel=%s", state["session_id"], state["channel"])
    return {
        **state,
        "messages": [HumanMessage(content=state["raw_text"])],
        "error": None,
    }


async def classify_node(state: MessageState) -> MessageState:
    """Classify intent + sentiment using structured output."""
    llm = get_llm()
    try:
        result: ClassifyResult = await llm.structured_output(
            messages=[{"role": "user", "content": state["raw_text"]}],
            schema=ClassifyResult,
            system="You are a message classifier for a customer support platform.",
        )
        return {**state, "intent": result.intent, "sentiment": result.sentiment}
    except Exception as exc:
        logger.error("Classify failed: %s", exc)
        return {**state, "intent": "chit_chat", "sentiment": "neutral", "error": str(exc)}


async def respond_node(state: MessageState) -> MessageState:
    """Generate a streaming LLM response."""
    llm = get_llm()
    history = state.get("messages", [])
    lc_messages = [
        {"role": "user" if isinstance(m, HumanMessage) else "assistant", "content": m.content}
        for m in history
    ]

    system = (
        "You are a helpful assistant. Be concise and friendly. "
        f"The user is reaching out via {state['channel']}."
    )

    full_response = await llm.chat(lc_messages, system=system)
    return {
        **state,
        "response_text": full_response,
        "messages": [*history, AIMessage(content=full_response)],
    }


async def escalate_node(state: MessageState) -> MessageState:
    """Route to human agent queue."""
    logger.warning("Escalating session=%s", state["session_id"])
    return {
        **state,
        "response_text": (
            "I've flagged your message for a human agent. "
            "You'll hear back within 1 hour."
        ),
        "delivery_status": "escalated",
    }


async def schedule_node(state: MessageState) -> MessageState:
    """Parse scheduling intent and respond."""
    llm = get_llm()
    resp = await llm.chat(
        [{"role": "user", "content": state["raw_text"]}],
        system="Extract scheduling details and confirm the appointment. Be brief.",
    )
    return {**state, "response_text": resp}


async def validate_node(state: MessageState) -> MessageState:
    """Safety-check the outbound response before delivery."""
    if not state.get("response_text"):
        return state

    llm = get_llm()
    try:
        result: ValidateResult = await llm.structured_output(
            messages=[{"role": "user", "content": state["response_text"]}],
            schema=ValidateResult,
            system=(
                "Check if this message is safe, polite, and appropriate to send "
                "to a customer. Return safe=false and issues if not."
            ),
        )
        if not result.safe:
            logger.warning("Validation failed issues=%s", result.issues)
            return {
                **state,
                "response_text": result.revised_text or "I'm sorry, I couldn't process that. Please try again.",
            }
    except Exception as exc:
        logger.error("Validate error: %s", exc)

    return state


async def deliver_node(state: MessageState) -> MessageState:
    """Hand off to delivery service (SMS / iMessage / API)."""
    # Actual delivery happens via broker → delivery_worker
    logger.info(
        "Deliver session=%s channel=%s len=%d",
        state["session_id"],
        state["channel"],
        len(state.get("response_text") or ""),
    )
    return {**state, "delivery_status": "queued"}


# ── Routing logic ─────────────────────────────────────────────────────────────

def route_by_intent(state: MessageState) -> str:
    intent = state.get("intent", "chit_chat")
    if intent == "escalate":
        return "escalate"
    if intent == "schedule":
        return "schedule"
    return "respond"


# ── Graph assembly ────────────────────────────────────────────────────────────

def build_agent_graph() -> StateGraph:
    g = StateGraph(MessageState)

    g.add_node("ingest",   ingest_node)
    g.add_node("classify", classify_node)
    g.add_node("respond",  respond_node)
    g.add_node("escalate", escalate_node)
    g.add_node("schedule", schedule_node)
    g.add_node("validate", validate_node)
    g.add_node("deliver",  deliver_node)

    g.set_entry_point("ingest")
    g.add_edge("ingest",   "classify")
    g.add_conditional_edges(
        "classify",
        route_by_intent,
        {"respond": "respond", "escalate": "escalate", "schedule": "schedule"},
    )
    g.add_edge("respond",  "validate")
    g.add_edge("escalate", "validate")
    g.add_edge("schedule", "validate")
    g.add_edge("validate", "deliver")
    g.add_edge("deliver",  END)

    return g.compile()


# Precompile once
agent_graph = build_agent_graph()


async def run_agent(
    session_id: str,
    user_id: str,
    channel: str,
    text: str,
    store: SessionStore,
) -> MessageState:
    """Run the full agent graph, persisting state to Redis."""
    checkpoint = await store.load_checkpoint(session_id) or {}

    initial_state: MessageState = {
        **checkpoint,
        "session_id": session_id,
        "user_id": user_id,
        "channel": channel,
        "raw_text": text,
        "messages": checkpoint.get("messages", []),
        "intent": None,
        "sentiment": None,
        "response_text": None,
        "delivery_status": None,
        "error": None,
        "retry_count": checkpoint.get("retry_count", 0),
    }

    final_state = await agent_graph.ainvoke(initial_state)

    # Persist for next turn
    await store.save_checkpoint(session_id, {
        "messages": [m.dict() for m in final_state.get("messages", [])],
        "retry_count": final_state.get("retry_count", 0),
    })
    await store.append_message(session_id, "user", text)
    await store.append_message(session_id, "assistant", final_state.get("response_text", ""))

    return final_state