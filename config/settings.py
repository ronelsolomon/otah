from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # ── LLM ────────────────────────────────────────────────────────────────
    ollama_base_url: str = "http://localhost:11434"
    primary_model: str = "llama3"          # ollama pull llama3
    fallback_model: str = "llama3"        # ollama pull llama3
    embed_model: str = "nomic-embed-text"  # ollama pull nomic-embed-text
    model_timeout: int = 60                # seconds

    # ── Broker ─────────────────────────────────────────────────────────────
    rabbitmq_url: str = "amqp://admin:admin@localhost:5672/msgplatform"
    max_retries: int = 3
    retry_delay_seconds: int = 5
    dlq_suffix: str = ".dlq"

    # ── Redis ──────────────────────────────────────────────────────────────
    redis_url: str = "redis://localhost:6379"
    session_ttl: int = 86_400              # 24 h
    idempotency_ttl: int = 3_600           # 1 h

    # ── API ────────────────────────────────────────────────────────────────
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    log_level: str = "info"

    # ── Delivery Channels ──────────────────────────────────────────────────
    sms_provider: str = "simulator"        # swap for twilio / vonage in prod

    class Config:
        env_file = ".env"


@lru_cache()
def get_settings() -> Settings:
    return Settings()
