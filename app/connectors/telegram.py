"""Telegram Bot API connector, Ops Digest reporter, and alert formatters."""

import html
from typing import Any
import httpx

from app.config import Settings
from app.connectors.base import BaseConnector, DeliveryResult
from app.models import DeliveryTarget


def format_telegram_message(event: dict[str, Any], payload: dict[str, Any]) -> str:
    """Format an incoming order/lead webhook into a rich Telegram alert with status."""
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    source = html.escape(str(event.get("source", payload.get("source", "generic"))))
    event_ref = html.escape(str(payload.get("event_id") or event.get("id") or "—"))
    customer = html.escape(str(data.get("customer_name") or data.get("customer") or "N/A"))
    email = html.escape(str(data.get("email") or "N/A"))
    amount = html.escape(str(data.get("amount") or data.get("total") or "0.00"))
    currency = html.escape(str(data.get("currency") or "USD"))
    order_status = html.escape(str(data.get("status") or "received"))
    hmac_badge = " · HMAC ✓" if event.get("signature_verified") else ""

    return (
        f"<b>Order Synced ✓</b> (<code>{source}</code>{hmac_badge})\n"
        f"<b>Event ID:</b> <code>{event_ref}</code>\n"
        f"<b>Order Status:</b> <code>{order_status}</code>\n"
        f"<b>Customer:</b> {customer}\n"
        f"<b>Email:</b> {email}\n"
        f"<b>Amount:</b> ${amount} {currency}\n"
        f"<b>Sync Status:</b> <code>SUCCEEDED ✓</code>"
    )


def format_ops_digest(kpis: dict[str, int], dlq_events: list[dict[str, Any]]) -> str:
    """Format a complete Live Ops summary report for Telegram."""
    lines = [
        "<b>webhook-sync-engine · Live Ops Report</b>",
        "",
        f"<b>Total Events:</b> {kpis.get('total', 0)}",
        f"<b>Succeeded:</b> {kpis.get('succeeded', 0)} ({kpis.get('auto_recovered', 0)} auto-recovered)",
        f"<b>Retrying:</b> {kpis.get('retrying', 0)}",
        f"<b>Dead-Letter:</b> {kpis.get('dead_letter', 0)}",
        f"<b>Duplicates Blocked:</b> {kpis.get('duplicates_blocked', 0)}",
        f"<b>Avg Latency:</b> {kpis.get('avg_latency_ms', 0)}ms",
    ]

    if dlq_events:
        lines.append("")
        lines.append("<b>Open Dead-Letter Events:</b>")
        for ev in dlq_events[:5]:
            err = html.escape(str(ev.get("last_error") or "Unknown error")[:80])
            src = html.escape(str(ev.get("source") or "generic"))
            lines.append(f"• <code>#{ev['id']}</code> ({src}): {err}")
    else:
        lines.append("")
        lines.append("<b>Dead-Letter Queue:</b> Empty ✓")

    return "\n".join(lines)


def format_dlq_alert(event: dict[str, Any], error_text: str) -> str:
    """Format an immediate Telegram alert when an event enters DEAD_LETTER."""
    src = html.escape(str(event.get("source") or "generic"))
    err = html.escape(error_text[:200])
    return (
        f"<b>DEAD-LETTER ALERT</b>\n"
        f"<b>Event:</b> <code>#{event['id']}</code> (<code>{src}</code>)\n"
        f"<b>Error:</b> {err}\n"
        f"<i>Action: Open Live Ops Dashboard to 1-click Replay.</i>"
    )


def format_recovery_alert(event: dict[str, Any]) -> str:
    """Format an alert when a retrying event recovers automatically."""
    src = html.escape(str(event.get("source") or "generic"))
    return (
        f"<b>AUTO-RECOVERED</b>\n"
        f"<b>Event:</b> <code>#{event['id']}</code> (<code>{src}</code>) succeeded after {event.get('retry_count', 0)} retries."
    )


async def send_telegram_text(
    settings: Settings,
    text: str,
    *,
    parse_mode: str = "HTML",
    client: httpx.AsyncClient | None = None,
) -> DeliveryResult:
    """Send an arbitrary formatted message to the configured Telegram chat."""
    if settings.telegram_dry_run or not (
        settings.telegram_bot_token.strip() and settings.telegram_chat_id.strip()
    ):
        return DeliveryResult(
            target=DeliveryTarget.TELEGRAM.value,
            succeeded=True,
            response_code=200,
        )

    url = f"https://api.telegram.org/bot{settings.telegram_bot_token.strip()}/sendMessage"
    body = {
        "chat_id": settings.telegram_chat_id.strip(),
        "text": text,
        "parse_mode": parse_mode,
    }

    try:
        if client is not None:
            resp = await client.post(url, json=body, timeout=10.0)
        else:
            async with httpx.AsyncClient(timeout=10.0) as async_client:
                resp = await async_client.post(url, json=body)

        if 200 <= resp.status_code < 300:
            return DeliveryResult(
                target=DeliveryTarget.TELEGRAM.value,
                succeeded=True,
                response_code=resp.status_code,
            )
        return DeliveryResult(
            target=DeliveryTarget.TELEGRAM.value,
            succeeded=False,
            response_code=resp.status_code,
            error_message=f"Telegram API error {resp.status_code}: {resp.text[:200]}",
        )
    except httpx.HTTPError as exc:
        return DeliveryResult(
            target=DeliveryTarget.TELEGRAM.value,
            succeeded=False,
            error_message=f"Telegram request failed: {exc}",
        )


async def send_telegram_document(
    settings: Settings,
    *,
    filename: str,
    content_bytes: bytes,
    caption: str = "",
    client: httpx.AsyncClient | None = None,
) -> DeliveryResult:
    """Upload a file (e.g. CSV report) directly to the configured Telegram chat."""
    if settings.telegram_dry_run or not (
        settings.telegram_bot_token.strip() and settings.telegram_chat_id.strip()
    ):
        return DeliveryResult(
            target=DeliveryTarget.TELEGRAM.value,
            succeeded=True,
            response_code=200,
        )

    url = f"https://api.telegram.org/bot{settings.telegram_bot_token.strip()}/sendDocument"
    form_data = {
        "chat_id": settings.telegram_chat_id.strip(),
        "caption": caption,
        "parse_mode": "HTML",
    }
    files = {"document": (filename, content_bytes, "text/csv")}

    try:
        if client is not None:
            resp = await client.post(url, data=form_data, files=files, timeout=15.0)
        else:
            async with httpx.AsyncClient(timeout=15.0) as async_client:
                resp = await async_client.post(url, data=form_data, files=files)

        if 200 <= resp.status_code < 300:
            return DeliveryResult(
                target=DeliveryTarget.TELEGRAM.value,
                succeeded=True,
                response_code=resp.status_code,
            )
        return DeliveryResult(
            target=DeliveryTarget.TELEGRAM.value,
            succeeded=False,
            response_code=resp.status_code,
            error_message=f"Telegram sendDocument error {resp.status_code}: {resp.text[:200]}",
        )
    except httpx.HTTPError as exc:
        return DeliveryResult(
            target=DeliveryTarget.TELEGRAM.value,
            succeeded=False,
            error_message=f"Telegram document upload failed: {exc}",
        )


class TelegramConnector(BaseConnector):
    """Sends formatted order/lead alerts to a Telegram chat."""

    target_name = DeliveryTarget.TELEGRAM.value

    def __init__(
        self,
        settings: Settings,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self._client = client

    async def send(self, event: dict[str, Any], payload: dict[str, Any]) -> DeliveryResult:
        """Send an alert to Telegram or simulate delivery in dry-run mode."""
        if self.settings.simulate_failure:
            return DeliveryResult(
                target=self.target_name,
                succeeded=False,
                response_code=503,
                error_message="Simulated Telegram API outage (503 Service Unavailable)",
            )

        text = format_telegram_message(event, payload)
        return await send_telegram_text(self.settings, text, client=self._client)
