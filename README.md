# otah

# Distributed AI Messaging Platform

A **production-grade**, fully local, distributed messaging platform combining
real-world delivery channels (SMS / iMessage-style) with an AI runtime powered
entirely by **Ollama** (open-source, no API keys needed).

---

## Architecture Overview

```
                  ┌──────────────────────────────────────────────────────┐
                  │                   Docker Network                      │
                  │                                                        │
 Client (HTTP) ──►│  FastAPI  ──► RabbitMQ ──► Agent Worker              │
                  │    │            │               │                      │
                  │    │ (SSE)      │ (DLQ)         │ LangGraph pipeline   │
                  │    │            ▼               ▼                      │
                  │    │         Dead-Letter    Ollama (LLM)               │
                  │    │         Queue                │                    │
                  │    │                             ▼                     │
                  │    └──────────────────►  Delivery Worker               │
                  │                         SMS / iMessage / Sim           │
                  │                                                        │
                  │  Redis ─────────────────────────────────────────────  │
                  │  • Session / conversation state                        │
                  │  • Idempotency keys                                    │
                  │  • LangGraph checkpoints                               │
                  └──────────────────────────────────────────────────────┘
                                      │
                  Prometheus ── Grafana  (observability)
```

### Request flow

1. `POST /messages` → FastAPI validates and **publishes** to `inbound` queue.
2. **Agent Worker** consumes → runs LangGraph graph:
   - `ingest` → `classify` (intent + sentiment via structured JSON)
   - Router → `respond` | `escalate` | `schedule`
   - `validate` (safety guardrail) → `deliver` (publishes to `outbound`)
3. **Delivery Worker** consumes `outbound` → dispatches to SMS / iMessage / sim.
4. All state is checkpointed in **Redis** for resumable, stateful conversations.

---

## Reliability Features

| Feature | Implementation |
|---|---|
| At-least-once delivery | RabbitMQ `persistent` messages + publisher confirms |
| Dead-letter queue (DLQ) | `x-dead-letter-exchange` on every queue |
| Retry with back-off | 3 retries, exponential delay (1 → 2 → 4 s) |
| Idempotency | Redis `SETNX` on `message_id` (publish + consume) |
| State checkpoint | Redis SETEX with 24 h TTL per session |
| LLM fallback | primary → fallback model on `httpx.HTTPError` |
| Structured output retry | `tenacity` retries JSON parse / Pydantic validation |
| Input guardrails | Length limit + prompt-injection regex patterns |
| Output validation | LLM self-check node before delivery |

---

## Tech Stack (100% free, local)

| Layer | Technology |
|---|---|
| Language | Python 3.12 |
| API | FastAPI + Uvicorn |
| Agent runtime | LangChain + LangGraph |
| LLM inference | Ollama (llama3 primary, mistral fallback) |
| Message broker | RabbitMQ 3.13 |
| State / cache | Redis 7.2 |
| Containers | Docker Compose |
| Observability | Prometheus + Grafana |

---

## Quick Start

### 1. Prerequisites

- Docker Desktop (or Docker + Docker Compose)
- 8 GB RAM minimum (16 GB recommended for GPU-less inference)
- `jq` for the model pull script

### 2. Start the stack

```bash
git clone <this-repo>
cd msgplatform

# Start all services
docker compose up -d

# Pull LLM models into Ollama (~8 GB total)
bash scripts/pull_models.sh
```

### 3. Verify health

```bash
curl http://localhost:8000/health
# → {"status":"ok","version":"1.0.0"}

# RabbitMQ management UI
open http://localhost:15672   # admin / admin

# Grafana dashboards
open http://localhost:3000    # admin / admin
```

### 4. Send a test message

```bash
# Async (enqueue)
curl -X POST http://localhost:8000/messages \
  -H "Content-Type: application/json" \
  -d '{"user_id": "user_123", "channel": "sms", "text": "What are your opening hours?"}'

# Streaming SSE (inline)
curl -N "http://localhost:8000/messages/my-session/stream?text=Hello!&channel=api"
```

### 5. Check conversation history

```bash
curl http://localhost:8000/sessions/my-session
```

---

## Scaling

```bash
# Scale agent workers horizontally
docker compose up -d --scale agent_worker=4

# Scale delivery workers
docker compose up -d --scale delivery_worker=2
```

---

## Production Channel Integration

Replace `SimulatedProvider` in `workers/delivery_worker.py`:

```python
# SMS via Twilio
from twilio.rest import Client
client = Client(account_sid, auth_token)
client.messages.create(to=user_id, from_="+1555...", body=text)

# iMessage via Apple Business Register
# Register at register.apple.com/business-chat
```

---

## Project Structure

```
msgplatform/
├── agents/
│   └── message_agent.py      # LangGraph stateful pipeline
├── api/
│   └── main.py               # FastAPI application
├── config/
│   ├── settings.py           # Pydantic settings
│   ├── rabbitmq.conf
│   ├── redis.conf
│   └── prometheus.yml
├── services/
│   ├── broker.py             # RabbitMQ DLQ/retry/idempotency
│   ├── llm_service.py        # Ollama streaming + fallback + guardrails
│   └── session_store.py      # Redis conversation state
├── workers/
│   ├── agent_worker.py       # Consumes inbound → runs agent graph
│   └── delivery_worker.py    # Consumes outbound → dispatches to channel
├── scripts/
│   └── pull_models.sh        # One-time model download
├── Dockerfile.api
├── Dockerfile.worker
├── docker-compose.yml
└── requirements.txt
```

---

## Observability & Incident Response

- **Prometheus** scrapes `/metrics` from the API, RabbitMQ, and Redis.
- **Grafana** dashboards: queue depth, DLQ spike alerts, LLM latency p99.
- **DLQ inspection**: browse `rabbitmq:15672` → queues ending in `.dlq`.
- **Manual retry**: `POST /messages/{id}/retry?queue=inbound`.
- **Root-cause traces**: correlation IDs propagate through all queue messages.