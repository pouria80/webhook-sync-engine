"""Google Sheets connector using gspread Service Account credentials."""

import asyncio
from pathlib import Path
from typing import Any

from app.config import Settings
from app.connectors.base import BaseConnector, DeliveryResult
from app.models import DeliveryTarget


def build_sheet_row(event: dict[str, Any], payload: dict[str, Any]) -> list[str]:
    """Normalize an event payload into a Google Sheets row."""
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    timestamp = str(event.get("created_at", ""))
    source = str(event.get("source", payload.get("source", "generic")))
    customer_name = str(data.get("customer_name") or data.get("customer") or "N/A")
    email = str(data.get("email") or "N/A")
    amount = str(data.get("amount") or data.get("total") or "0.00")
    status = str(data.get("status") or "received")
    return [timestamp, source, customer_name, email, amount, status]


class SheetsConnector(BaseConnector):
    """Appends normalized event rows to a Google Sheet."""

    target_name = DeliveryTarget.GOOGLE_SHEETS.value

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def _append_sync(self, row: list[str]) -> None:
        import gspread

        client = gspread.service_account(filename=self.settings.google_credentials_file)
        sheet = client.open(self.settings.google_sheet_name).sheet1
        sheet.append_row(row, value_input_option="USER_ENTERED")

    async def send(self, event: dict[str, Any], payload: dict[str, Any]) -> DeliveryResult:
        """Append a normalized row to Google Sheets or simulate in dry-run mode."""
        if self.settings.simulate_failure:
            return DeliveryResult(
                target=self.target_name,
                succeeded=False,
                response_code=429,
                error_message="Simulated Google Sheets rate limit (429 Too Many Requests)",
            )

        creds_path = self.settings.google_credentials_file.strip()
        if self.settings.sheets_dry_run or not creds_path or not Path(creds_path).exists():
            return DeliveryResult(
                target=self.target_name,
                succeeded=True,
                response_code=200,
            )

        row = build_sheet_row(event, payload)
        try:
            await asyncio.to_thread(self._append_sync, row)
            return DeliveryResult(
                target=self.target_name,
                succeeded=True,
                response_code=200,
            )
        except Exception as exc:
            return DeliveryResult(
                target=self.target_name,
                succeeded=False,
                error_message=f"Google Sheets append failed: {exc}",
            )
