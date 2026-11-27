"""Application configuration loaded from environment variables."""

from functools import lru_cache
from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for webhook-sync-engine."""

    webhook_api_key: str = "change-me-super-secret"
    webhook_signing_secret: str = ""
    database_path: str = "./data/sync_engine.db"
    retry_delays_seconds: str = "5,15,45"
    max_retries: int = 3
    worker_poll_interval_seconds: float = 2.0

    # Telegram Connector
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    telegram_dry_run: bool = True

    # Google Sheets Connector
    google_credentials_file: str = ""
    google_sheet_name: str = "Webhook_Orders_Demo"
    sheets_dry_run: bool = True

    # Demo simulation toggle
    simulate_failure: bool = False

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @property
    def retry_delays(self) -> list[int]:
        """Parse comma-separated retry delays into a list of integers."""
        delays: list[int] = []
        for raw in self.retry_delays_seconds.split(","):
            stripped = raw.strip()
            if stripped:
                delays.append(int(stripped))
        return delays or [5, 15, 45]

    @property
    def resolved_database_path(self) -> Path:
        """Return the database path as a Path object."""
        return Path(self.database_path)


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
