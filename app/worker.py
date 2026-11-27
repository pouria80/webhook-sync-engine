"""Async background retry worker with per-target delivery tracking and exponential backoff."""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta, timezone
import json
import logging
import time
from typing import Any

from app.config import Settings
from app.connectors import BaseConnector, DeliveryResult, SheetsConnector, TelegramConnector
from app.connectors.telegram import format_dlq_alert, format_recovery_alert, send_telegram_text
from app.database import (
    fetch_due_events,
    get_succeeded_targets,
    mark_event_dead_letter,
    mark_event_processing,
    mark_event_retrying,
    mark_event_succeeded,
    record_delivery_log,
)
from app.models import DeliveryTarget

logger = logging.getLogger(__name__)

DispatchFn = Callable[[dict[str, Any], Settings], Awaitable[None]]


def compute_retry_delay(retry_index: int, delays: list[int]) -> int:
    """Return delay in seconds for the given zero-based retry index."""
    if retry_index < len(delays):
        return delays[retry_index]
    base = delays[0] if delays else 5
    return int(base * (3 ** retry_index))


class RetryWorker:
    """Polls SQLite for PENDING and due RETRYING events and dispatches them."""

    def __init__(
        self,
        settings: Settings,
        dispatch_fn: DispatchFn | None = None,
        connectors: Sequence[BaseConnector] | None = None,
    ) -> None:
        self.settings = settings
        self.dispatch_fn = dispatch_fn
        self.connectors: list[BaseConnector] = (
            list(connectors)
            if connectors is not None
            else [TelegramConnector(settings), SheetsConnector(settings)]
        )
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        """Start the background polling loop."""
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name="webhook-retry-worker")

    async def stop(self) -> None:
        """Signal the background polling loop to stop and wait for exit."""
        self._stop_event.set()
        if self._task is not None:
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run_loop(self) -> None:
        """Run periodic polling until stop is requested."""
        while not self._stop_event.is_set():
            try:
                await self.process_once()
            except Exception:
                logger.exception("Unhandled error in retry worker poll cycle")

            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.worker_poll_interval_seconds,
                )
            except asyncio.TimeoutError:
                continue

    async def process_once(self, now: datetime | None = None) -> int:
        """Process all currently due events once and return the count handled."""
        current_time = now or datetime.now(timezone.utc)
        due_events = fetch_due_events(
            self.settings.database_path,
            now_iso=current_time.isoformat(),
        )
        processed = 0
        for event in due_events:
            event_id = int(event["id"])
            if not mark_event_processing(self.settings.database_path, event_id):
                continue
            processed += 1
            await self._handle_event(event, current_time)
        return processed

    async def _handle_event(self, event: dict[str, Any], current_time: datetime) -> None:
        """Dispatch a single event and update its state based on outcome."""
        event_id = int(event["id"])
        if self.dispatch_fn is not None:
            await self._handle_custom_dispatch(event, event_id, current_time)
            return

        already_succeeded = get_succeeded_targets(self.settings.database_path, event_id)
        try:
            payload = json.loads(event["payload_json"])
        except json.JSONDecodeError:
            payload = {}

        errors: list[str] = []
        for connector in self.connectors:
            if connector.target_name in already_succeeded:
                continue

            started = time.perf_counter()
            try:
                result = await connector.send(event, payload)
            except Exception as exc:
                result = DeliveryResult(
                    target=connector.target_name,
                    succeeded=False,
                    error_message=str(exc) or exc.__class__.__name__,
                )
            duration_ms = max(1, round((time.perf_counter() - started) * 1000))

            record_delivery_log(
                self.settings.database_path,
                event_id=event_id,
                target=result.target,
                status="SUCCEEDED" if result.succeeded else "FAILED",
                response_code=result.response_code,
                duration_ms=duration_ms,
                error_message=result.error_message,
            )

            if not result.succeeded:
                errors.append(f"{result.target}: {result.error_message or 'delivery failed'}")

        if errors:
            await self._schedule_retry_or_dlq(event, "; ".join(errors), current_time)
        else:
            mark_event_succeeded(self.settings.database_path, event_id)
            if int(event.get("retry_count", 0)) > 0 and not self.settings.simulate_failure:
                await send_telegram_text(self.settings, format_recovery_alert(event))

    async def _handle_custom_dispatch(
        self,
        event: dict[str, Any],
        event_id: int,
        current_time: datetime,
    ) -> None:
        """Handle custom injected dispatch_fn (used by unit tests)."""
        assert self.dispatch_fn is not None
        try:
            await self.dispatch_fn(event, self.settings)
        except Exception as exc:
            error_text = str(exc) or exc.__class__.__name__
            record_delivery_log(
                self.settings.database_path,
                event_id=event_id,
                target=DeliveryTarget.WEBHOOK.value,
                status="FAILED",
                error_message=error_text,
            )
            await self._schedule_retry_or_dlq(event, error_text, current_time)
        else:
            record_delivery_log(
                self.settings.database_path,
                event_id=event_id,
                target=DeliveryTarget.WEBHOOK.value,
                status="SUCCEEDED",
                response_code=200,
            )
            mark_event_succeeded(self.settings.database_path, event_id)

    async def _schedule_retry_or_dlq(
        self,
        event: dict[str, Any],
        error_text: str,
        current_time: datetime,
    ) -> None:
        """Schedule exponential backoff retry or move exhausted event to DEAD_LETTER."""
        event_id = int(event["id"])
        retry_count = int(event["retry_count"])
        max_retries = int(event["max_retries"])

        if retry_count < max_retries:
            delay_seconds = compute_retry_delay(retry_count, self.settings.retry_delays)
            next_retry_at = (current_time + timedelta(seconds=delay_seconds)).isoformat()
            mark_event_retrying(
                self.settings.database_path,
                event_id=event_id,
                retry_count=retry_count + 1,
                next_retry_at=next_retry_at,
                last_error=error_text,
            )
        else:
            mark_event_dead_letter(
                self.settings.database_path,
                event_id=event_id,
                last_error=error_text,
            )
            if not self.settings.simulate_failure:
                await send_telegram_text(self.settings, format_dlq_alert(event, error_text))
