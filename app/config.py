from __future__ import annotations

from functools import lru_cache
from typing import List

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "Tomato Live"
    environment: str = "development"
    log_level: str = "INFO"

    # Storage
    database_url: str = "sqlite+aiosqlite:///./tomato_live.db"
    redis_url: str = "redis://localhost:6379/0"

    @field_validator("database_url")
    @classmethod
    def normalize_postgres_url(cls, value: str) -> str:
        # Render / Railway / Heroku supply postgres:// or postgresql://; SQLAlchemy async needs +asyncpg
        if value.startswith("postgres://"):
            return "postgresql+asyncpg://" + value[len("postgres://"):]
        if value.startswith("postgresql://"):
            return "postgresql+asyncpg://" + value[len("postgresql://"):]
        return value

    # Auth / JWT
    jwt_secret: str = "tomato-live-dev-secret-change-in-production"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    # Payment webhook (exact eval secret default)
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300

    # Evaluation hooks
    enable_eval_hooks: bool = False

    # Dispatch & location
    offer_ttl_seconds: int = 30
    rider_offline_seconds: int = 60
    dispatch_search_radii_km: str = "3,6,12,20"
    dispatch_poll_interval_seconds: float = 0.5
    dispatch_worker_concurrency: int = 4
    location_db_flush_interval_seconds: float = 10.0

    # Batching (Bonus)
    enable_batching: bool = True
    batch_pickup_max_km: float = 1.0
    batch_max_detour_km: float = 1.8

    # Surge & pricing (Bonus)
    base_delivery_fee: float = 25.0
    enable_surge: bool = True
    max_surge_multiplier: float = 2.0

    # Rate limiting (Bonus)
    enable_rate_limit: bool = True
    rate_limit_default_per_min: int = 600
    rate_limit_location_per_min: int = 1200
    rate_limit_auth_per_min: int = 120

    # SLA thresholds for AI delay classification
    prep_sla_minutes: float = 15.0
    dispatch_wait_sla_seconds: float = 90.0
    transit_speed_baseline_mps: float = 6.5

    # Optional LLM credentials for AI support (falls back to deterministic tool-calling)
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.0-flash"

    # CORS
    cors_origins: str = "*"

    @property
    def search_radii(self) -> List[float]:
        values: List[float] = []
        for part in self.dispatch_search_radii_km.split(","):
            part = part.strip()
            if part:
                values.append(float(part))
        return values or [3.0, 6.0, 12.0, 20.0]

    @property
    def cors_origin_list(self) -> List[str]:
        if self.cors_origins.strip() == "*":
            return ["*"]
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")


@lru_cache
def get_settings() -> Settings:
    return Settings()
