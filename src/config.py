"""Typed environment configuration loaded from .env."""

from typing import Optional
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # MQTT Broker
    mqtt_host: str = Field(default="localhost")
    mqtt_port: int = Field(default=1883, ge=1, le=65535)
    mqtt_topic: str = Field(default="sensors/#")
    mqtt_username: Optional[str] = Field(default=None)
    mqtt_password: Optional[str] = Field(default=None)

    # PostgreSQL / TimescaleDB
    postgres_host: str = Field(default="localhost")
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = Field(default="sensor_db")
    postgres_user: str = Field(default="sensor_user")
    postgres_password: str = Field(default="change_me_local_only")

    # Buffering & Liveness
    flush_batch_size: int = Field(default=100, ge=1, le=10000)
    flush_interval_sec: float = Field(default=5.0, gt=0.1)
    heartbeat_interval_sec: float = Field(default=5.0, gt=0.5)
    log_level: str = Field(default="INFO")

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def get_settings() -> Settings:
    return Settings()
