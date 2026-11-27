"""Shared async connector interface and delivery result model."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class DeliveryResult:
    """Outcome of a single connector delivery attempt."""

    target: str
    succeeded: bool
    response_code: int | None = None
    error_message: str | None = None


class BaseConnector(ABC):
    """Abstract base class for downstream webhook connectors."""

    target_name: str

    @abstractmethod
    async def send(self, event: dict[str, Any], payload: dict[str, Any]) -> DeliveryResult:
        """Deliver an event payload to the downstream target."""
