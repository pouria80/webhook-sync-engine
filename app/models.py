"""Pydantic schemas and domain constants for webhook-sync-engine."""

from enum import StrEnum
from typing import Any
from pydantic import BaseModel, ConfigDict, Field


class EventStatus(StrEnum):
    """Lifecycle states for an ingested webhook event."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    SUCCEEDED = "SUCCEEDED"
    RETRYING = "RETRYING"
    DEAD_LETTER = "DEAD_LETTER"


class DeliveryTarget(StrEnum):
    """Supported downstream delivery targets."""

    TELEGRAM = "telegram"
    GOOGLE_SHEETS = "google_sheets"
    WEBHOOK = "webhook"


class WebhookIngestRequest(BaseModel):
    """Flexible incoming webhook payload schema."""

    model_config = ConfigDict(extra="allow")

    source: str = Field(default="generic", min_length=1, max_length=100)
    event_id: str | None = None
    data: dict[str, Any] | None = None


class WebhookIngestResponse(BaseModel):
    """Response returned by POST /webhooks/ingest."""

    status: str
    event_id: int
    idempotency_key: str


class HealthResponse(BaseModel):
    """Response returned by GET /health."""

    status: str = "ok"
