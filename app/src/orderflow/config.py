"""Application configuration loaded from environment variables."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://app_user:app_pass@postgres:5432/env_active_db"
    sync_database_url: str = "postgresql+psycopg://app_user:app_pass@postgres:5432/env_active_db"
    redis_url: str = "redis://redis:6379/0"
    rabbitmq_url: str = "amqp://guest:guest@rabbitmq:5672/"

    webhook_secret: str = "orderflow-webhook-secret-key"
    price_cache_ttl_seconds: int = 300
    order_lock_ttl_seconds: int = 5

    billing_max_retries: int = 3
    billing_retry_base_delay: float = 0.2

    webhook_timeout_seconds: float = 1.0
    webhook_cb_failure_threshold: int = 3
    webhook_cb_cooldown_seconds: float = 15.0

    outbox_poll_interval: float = 0.3
    api_host: str = "0.0.0.0"
    api_port: int = 8000


@lru_cache
def get_settings() -> Settings:
    return Settings()
