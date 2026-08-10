from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CDC_", env_file=".env", extra="ignore")

    pg_dsn: str = "postgresql://ledger:ledger@127.0.0.1:5432/cdc"
    batch: int = Field(default=500, gt=0)
    poll_ms: int = Field(default=25, gt=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()
