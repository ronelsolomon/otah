"""
services/broker.py
──────────────────
RabbitMQ wrapper providing:
  • Durable queues with dead-letter exchange (DLQ)
  • Per-message retry counter with exponential back-off
  • Idempotency guard via Redis SETNX
  • Publisher confirms for at-least-once delivery
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Awaitable

import aio_pika
import aio_pika.abc
from redis.asyncio import Redis

from config.settings import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

# ── Queue topology ─────────────────────────────────────────────────────────────
EXCHANGE_NAME = "msgplatform"
DLX_NAME = "msgplatform.dlx"

QUEUES = {
    "inbound":   {"routing_key": "msg.inbound",   "ttl_ms": 60_000},
    "agent":     {"routing_key": "msg.agent",     "ttl_ms": 120_000},
    "outbound":  {"routing_key": "msg.outbound",  "ttl_ms": 60_000},
    "scheduled": {"routing_key": "msg.scheduled", "ttl_ms": 300_000},
}


class BrokerService:
    def __init__(self):
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._exchange: aio_pika.abc.AbstractExchange | None = None
        self._redis: Redis | None = None

    # ── lifecycle ────────────────────────────────────────────────────────────

    async def connect(self) -> None:
        self._redis = Redis.from_url(settings.redis_url, decode_responses=True)
        self._connection = await aio_pika.connect_robust(
            settings.rabbitmq_url,
            heartbeat=30,
        )
        self._channel = await self._connection.channel()
        await self._channel.set_qos(prefetch_count=10)
        await self._declare_topology()
        logger.info("Broker connected and topology declared")

    async def close(self) -> None:
        if self._connection:
            await self._connection.close()
        if self._redis:
            await self._redis.aclose()

    # ── topology ─────────────────────────────────────────────────────────────

    async def _declare_topology(self) -> None:
        # Dead-letter exchange
        dlx = await self._channel.declare_exchange(
            DLX_NAME, aio_pika.ExchangeType.DIRECT, durable=True
        )
        # Main exchange
        self._exchange = await self._channel.declare_exchange(
            EXCHANGE_NAME, aio_pika.ExchangeType.DIRECT, durable=True
        )

        for name, cfg in QUEUES.items():
            rk = cfg["routing_key"]
            dlq_name = f"{name}{settings.dlq_suffix}"

            # DLQ (no TTL, no DLX)
            dlq = await self._channel.declare_queue(dlq_name, durable=True)
            await dlq.bind(dlx, routing_key=rk)

            # Main queue → DLX on expiry / rejection
            q = await self._channel.declare_queue(
                name,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": DLX_NAME,
                    "x-dead-letter-routing-key": rk,
                    "x-message-ttl": cfg["ttl_ms"],
                },
            )
            await q.bind(self._exchange, routing_key=rk)

    # ── publish ───────────────────────────────────────────────────────────────

    async def publish(
        self,
        routing_key: str,
        payload: dict[str, Any],
        *,
        message_id: str | None = None,
        correlation_id: str | None = None,
        priority: int = 0,
    ) -> str:
        mid = message_id or str(uuid.uuid4())

        # Idempotency: skip if already published recently
        idem_key = f"idem:pub:{mid}"
        if not await self._redis.set(idem_key, "1", nx=True, ex=settings.idempotency_ttl):
            logger.warning("Duplicate publish suppressed mid=%s", mid)
            return mid

        body = json.dumps({**payload, "_meta": {"published_at": _now(), "retry": 0}})
        message = aio_pika.Message(
            body=body.encode(),
            message_id=mid,
            correlation_id=correlation_id or mid,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            priority=priority,
            content_type="application/json",
        )
        await self._exchange.publish(message, routing_key=routing_key)
        logger.debug("Published mid=%s rk=%s", mid, routing_key)
        return mid

    # ── consume ───────────────────────────────────────────────────────────────

    async def consume(
        self,
        queue_name: str,
        handler: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        queue = await self._channel.get_queue(queue_name)

        async def _process(msg: aio_pika.abc.AbstractIncomingMessage) -> None:
            async with msg.process(requeue=False):
                payload = json.loads(msg.body)
                meta = payload.get("_meta", {})
                mid = msg.message_id or "unknown"
                retry = meta.get("retry", 0)

                # Idempotency: skip already-processed
                idem_key = f"idem:proc:{mid}"
                if not await self._redis.set(
                    idem_key, "1", nx=True, ex=settings.idempotency_ttl
                ):
                    logger.info("Idempotency skip mid=%s", mid)
                    return

                try:
                    await handler(payload)
                    logger.debug("Processed mid=%s retry=%d", mid, retry)
                except Exception as exc:
                    logger.error("Handler error mid=%s retry=%d: %s", mid, retry, exc)
                    if retry < settings.max_retries:
                        await asyncio.sleep(settings.retry_delay_seconds * (2 ** retry))
                        payload["_meta"]["retry"] = retry + 1
                        # Re-publish with incremented retry counter
                        rk = QUEUES.get(queue_name, {}).get("routing_key", queue_name)
                        await self._republish(rk, payload, mid)
                    else:
                        logger.error("Max retries exhausted mid=%s → DLQ", mid)
                        raise  # triggers DLX routing

        await queue.consume(_process)
        logger.info("Consuming queue=%s", queue_name)
        await asyncio.Future()  # run forever

    async def _republish(self, rk: str, payload: dict, original_mid: str) -> None:
        new_mid = str(uuid.uuid4())
        body = json.dumps(payload)
        msg = aio_pika.Message(
            body=body.encode(),
            message_id=new_mid,
            correlation_id=original_mid,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            content_type="application/json",
        )
        await self._exchange.publish(msg, routing_key=rk)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ── singleton ─────────────────────────────────────────────────────────────────

_broker: BrokerService | None = None


async def get_broker() -> BrokerService:
    global _broker
    if _broker is None:
        _broker = BrokerService()
        await _broker.connect()
    return _broker


@asynccontextmanager
async def broker_lifespan():
    b = await get_broker()
    try:
        yield b
    finally:
        await b.close()