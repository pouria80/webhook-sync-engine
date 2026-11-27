"""FastAPI entrypoint, lifespan worker management, webhook routes, and Live Ops Dashboard."""

from contextlib import asynccontextmanager
import csv
import hashlib
import hmac
import io
import json
from pathlib import Path
from typing import Annotated
import uuid

from fastapi import FastAPI, Form, Header, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.templating import Jinja2Templates

from app.config import Settings, get_settings
from app.connectors.sheets import build_sheet_row
from app.connectors.telegram import (
    format_ops_digest,
    format_telegram_message,
    send_telegram_document,
    send_telegram_text,
)
from app.database import (
    get_delivery_logs,
    get_event_by_id,
    get_kpi_counts,
    init_db,
    insert_event_idempotent,
    list_recent_events,
    replay_all_failed,
    replay_event,
)
from app.models import HealthResponse, WebhookIngestRequest, WebhookIngestResponse
from app.worker import RetryWorker

TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"


def _resolve_idempotency_key(
    payload: WebhookIngestRequest,
    x_idempotency_key: str | None,
) -> str:
    """Return explicit X-Idempotency-Key or derive deterministic SHA-256 key."""
    if x_idempotency_key and x_idempotency_key.strip():
        return x_idempotency_key.strip()

    if payload.event_id and payload.event_id.strip():
        raw = f"{payload.source}:{payload.event_id.strip()}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    raise HTTPException(
        status_code=422,
        detail="Either X-Idempotency-Key header or event_id in payload is required",
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure a FastAPI application instance."""
    resolved_settings = settings or get_settings()
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        init_db(resolved_settings.database_path)
        worker = RetryWorker(resolved_settings)
        application.state.worker = worker
        worker.start()
        try:
            yield
        finally:
            await worker.stop()

    application = FastAPI(
        title="webhook-sync-engine",
        version="0.4.0",
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings

    def _is_telegram_dry_run() -> bool:
        return resolved_settings.telegram_dry_run or not (
            resolved_settings.telegram_bot_token.strip()
            and resolved_settings.telegram_chat_id.strip()
        )

    def _build_dashboard_context(
        status_filter: str | None = None,
        search_query: str | None = None,
    ) -> dict:
        active_filter = status_filter or "ALL"
        q_val = (search_query or "").strip()
        kpis = get_kpi_counts(resolved_settings.database_path)
        events = list_recent_events(
            resolved_settings.database_path,
            status_filter=None if active_filter == "ALL" else active_filter,
            search_query=q_val or None,
        )
        total = kpis["total"]
        success_rate = round((kpis["succeeded"] / total) * 100) if total > 0 else 100
        return {
            "kpis": kpis,
            "events": events,
            "active_filter": active_filter,
            "search_query": q_val,
            "success_rate": success_rate,
            "simulate_failure": resolved_settings.simulate_failure,
            "telegram_live": not _is_telegram_dry_run(),
        }

    def _render_events_partial(
        request: Request,
        status_filter: str | None = None,
        search_query: str | None = None,
    ) -> HTMLResponse:
        return templates.TemplateResponse(
            request=request,
            name="partials/events_table.html",
            context=_build_dashboard_context(status_filter, search_query),
        )

    @application.get("/health", response_model=HealthResponse)
    async def health() -> HealthResponse:
        """Liveness check endpoint."""
        return HealthResponse(status="ok")

    @application.get("/", response_class=HTMLResponse)
    async def dashboard(
        request: Request,
        status_filter: Annotated[str | None, Query(alias="status")] = None,
        q: Annotated[str | None, Query()] = None,
    ) -> HTMLResponse:
        """Render the Live Ops Dashboard."""
        return templates.TemplateResponse(
            request=request,
            name="index.html",
            context=_build_dashboard_context(status_filter, q),
        )

    @application.get("/partials/events", response_class=HTMLResponse)
    async def events_partial(
        request: Request,
        status_filter: Annotated[str | None, Query(alias="status")] = None,
        q: Annotated[str | None, Query()] = None,
    ) -> HTMLResponse:
        """Return the HTMX-swappable KPIs, pipeline bar, and events table partial."""
        return _render_events_partial(request, status_filter=status_filter, search_query=q)

    @application.get("/events/{event_id}/inspect", response_class=HTMLResponse)
    async def inspect_event(event_id: int, request: Request) -> HTMLResponse:
        """Render the Event Inspector modal with payload, logs, and realistic target previews."""
        event = get_event_by_id(resolved_settings.database_path, event_id)
        if event is None:
            raise HTTPException(status_code=404, detail="Event not found")

        try:
            payload = json.loads(event["payload_json"])
        except json.JSONDecodeError:
            payload = {}

        logs = get_delivery_logs(resolved_settings.database_path, event_id)
        return templates.TemplateResponse(
            request=request,
            name="partials/event_inspector.html",
            context={
                "event": event,
                "logs": logs,
                "pretty_payload": json.dumps(payload, indent=2),
                "telegram_preview": format_telegram_message(event, payload),
                "sheets_row": build_sheet_row(event, payload),
            },
        )

    @application.post(
        "/webhooks/ingest",
        response_model=WebhookIngestResponse,
        responses={
            200: {"description": "Duplicate webhook ignored"},
            202: {"description": "Webhook accepted for processing"},
            401: {"description": "Invalid or missing API key / signature"},
        },
    )
    async def ingest_webhook(
        request: Request,
        payload: WebhookIngestRequest,
        x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
        x_idempotency_key: Annotated[str | None, Header(alias="X-Idempotency-Key")] = None,
        x_webhook_signature: Annotated[str | None, Header(alias="X-Webhook-Signature")] = None,
    ) -> JSONResponse:
        """Authenticate, verify optional HMAC-SHA256 signature, deduplicate, and enqueue."""
        if not x_api_key or not hmac.compare_digest(x_api_key, resolved_settings.webhook_api_key):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing X-API-Key",
            )

        signing_secret = resolved_settings.webhook_signing_secret.strip()
        signature_verified = False
        if x_webhook_signature is not None:
            secret = signing_secret or resolved_settings.webhook_api_key
            raw_body = await request.body()
            expected_hex = hmac.new(
                secret.encode("utf-8"),
                raw_body,
                hashlib.sha256,
            ).hexdigest()
            provided = x_webhook_signature.strip()
            if provided.startswith("sha256="):
                provided = provided[7:]
            if not hmac.compare_digest(provided.lower(), expected_hex.lower()):
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid X-Webhook-Signature",
                )
            signature_verified = True
        elif signing_secret:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing X-Webhook-Signature",
            )

        idempotency_key = _resolve_idempotency_key(payload, x_idempotency_key)
        payload_json = json.dumps(payload.model_dump(), separators=(",", ":"), sort_keys=True)

        event_id, created = insert_event_idempotent(
            resolved_settings.database_path,
            idempotency_key=idempotency_key,
            source=payload.source,
            payload_json=payload_json,
            max_retries=resolved_settings.max_retries,
            signature_verified=signature_verified,
        )

        if not created:
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "status": "duplicate_ignored",
                    "event_id": event_id,
                    "idempotency_key": idempotency_key,
                },
            )

        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={
                "status": "accepted",
                "event_id": event_id,
                "idempotency_key": idempotency_key,
            },
        )

    def _build_events_csv_bytes() -> tuple[bytes, int]:
        events = list_recent_events(resolved_settings.database_path, limit=500)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            [
                "id",
                "source",
                "idempotency_key",
                "customer_name",
                "email",
                "amount",
                "currency",
                "status",
                "retry_count",
                "duplicate_count",
                "signature_verified",
                "last_error",
                "created_at",
            ]
        )
        for ev in events:
            writer.writerow(
                [
                    ev["id"],
                    ev["source"],
                    ev["idempotency_key"],
                    ev["customer_name"],
                    ev["customer_email"],
                    ev["amount"],
                    ev["currency"],
                    ev["status"],
                    ev["retry_count"],
                    ev["duplicate_count"],
                    bool(ev.get("signature_verified")),
                    ev["last_error"] or "",
                    ev["created_at"],
                ]
            )
        return buf.getvalue().encode("utf-8-sig"), len(events)

    @application.get("/events/export.csv")
    async def export_events_csv() -> StreamingResponse:
        """Export recent webhook events as a downloadable CSV file."""
        csv_bytes, _ = _build_events_csv_bytes()
        return StreamingResponse(
            iter([csv_bytes]),
            media_type="text/csv",
            headers={"Content-Disposition": 'attachment; filename="webhook-events.csv"'},
        )

    @application.post("/events/export-telegram", response_model=None)
    async def export_events_to_telegram(
        request: Request,
        hx_request: Annotated[str | None, Header(alias="HX-Request")] = None,
    ) -> HTMLResponse | JSONResponse:
        """Generate the CSV report and upload it directly to Telegram."""
        csv_bytes, row_count = _build_events_csv_bytes()
        filename = "webhook-events-report.csv"
        caption = f"<b>CSV Export</b> · {row_count} webhook events attached."
        result = await send_telegram_document(
            resolved_settings,
            filename=filename,
            content_bytes=csv_bytes,
            caption=caption,
        )
        is_dry_run = _is_telegram_dry_run()

        if hx_request:
            preview_html = (
                f"<b>File:</b> <code>{filename}</code>\n"
                f"<b>Rows Exported:</b> {row_count}\n"
                f"<b>Columns:</b> id, source, customer, email, amount, status, retries, HMAC"
            )
            return templates.TemplateResponse(
                request=request,
                name="partials/telegram_report_modal.html",
                context={
                    "modal_title": "CSV Report Sent to Telegram",
                    "report_html": preview_html,
                    "is_dry_run": is_dry_run,
                    "succeeded": result.succeeded,
                    "error_message": result.error_message,
                },
            )

        return JSONResponse(
            status_code=status.HTTP_200_OK if result.succeeded else status.HTTP_502_BAD_GATEWAY,
            content={
                "status": "sent" if result.succeeded else "failed",
                "dry_run": is_dry_run,
                "filename": filename,
                "rows": row_count,
                "error": result.error_message,
            },
        )

    @application.post("/reports/telegram", response_model=None)
    async def send_telegram_report(
        request: Request,
        hx_request: Annotated[str | None, Header(alias="HX-Request")] = None,
    ) -> HTMLResponse | JSONResponse:
        """Send a complete Live Ops Digest report to Telegram."""
        kpis = get_kpi_counts(resolved_settings.database_path)
        dlq_events = list_recent_events(
            resolved_settings.database_path,
            limit=5,
            status_filter="DEAD_LETTER",
        )
        report_html = format_ops_digest(kpis, dlq_events)
        result = await send_telegram_text(resolved_settings, report_html)
        is_dry_run = resolved_settings.telegram_dry_run or not (
            resolved_settings.telegram_bot_token.strip()
            and resolved_settings.telegram_chat_id.strip()
        )

        if hx_request:
            return templates.TemplateResponse(
                request=request,
                name="partials/telegram_report_modal.html",
                context={
                    "report_html": report_html,
                    "is_dry_run": is_dry_run,
                    "succeeded": result.succeeded,
                    "error_message": result.error_message,
                },
            )

        return JSONResponse(
            status_code=status.HTTP_200_OK if result.succeeded else status.HTTP_502_BAD_GATEWAY,
            content={
                "status": "sent" if result.succeeded else "failed",
                "dry_run": is_dry_run,
                "report": report_html,
                "error": result.error_message,
            },
        )

    @application.post("/demo/playground", response_model=None)
    async def demo_playground(
        request: Request,
        payload_json: Annotated[str, Form()],
        sign_hmac: Annotated[str | None, Form()] = None,
        hx_request: Annotated[str | None, Header(alias="HX-Request")] = None,
    ) -> HTMLResponse | JSONResponse:
        """Ingest a custom JSON payload from the Interactive Webhook Playground."""
        try:
            parsed = json.loads(payload_json)
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=422, detail=f"Invalid JSON: {exc}") from exc

        if not isinstance(parsed, dict):
            raise HTTPException(status_code=422, detail="Payload must be a JSON object")

        source = str(parsed.get("source") or "custom").strip() or "custom"
        ev_ref = str(parsed.get("event_id") or f"pg-{uuid.uuid4().hex[:8]}").strip()
        idempotency_key = hashlib.sha256(f"{source}:{ev_ref}".encode("utf-8")).hexdigest()

        event_id, _ = insert_event_idempotent(
            resolved_settings.database_path,
            idempotency_key=idempotency_key,
            source=source,
            payload_json=json.dumps(parsed, separators=(",", ":"), sort_keys=True),
            max_retries=resolved_settings.max_retries,
            signature_verified=bool(sign_hmac),
        )

        if hx_request:
            return _render_events_partial(request)
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={"status": "accepted", "event_id": event_id},
        )

    @application.post("/events/replay-all", response_model=None)
    async def replay_all_events(
        request: Request,
        hx_request: Annotated[str | None, Header(alias="HX-Request")] = None,
    ) -> HTMLResponse | JSONResponse:
        """Re-queue all DEAD_LETTER and RETRYING events in one click."""
        count = replay_all_failed(resolved_settings.database_path)
        if hx_request:
            return _render_events_partial(request)
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"status": "replayed", "count": count},
        )

    @application.post("/events/{event_id}/replay", response_model=None)
    async def replay_failed_event(
        event_id: int,
        request: Request,
        hx_request: Annotated[str | None, Header(alias="HX-Request")] = None,
    ) -> HTMLResponse | JSONResponse:
        """Re-queue a DEAD_LETTER or RETRYING event for immediate replay."""
        outcome = replay_event(resolved_settings.database_path, event_id)
        if outcome == "not_found":
            raise HTTPException(status_code=404, detail="Event not found")
        if outcome == "invalid_state":
            raise HTTPException(
                status_code=409,
                detail="Only DEAD_LETTER or RETRYING events can be replayed",
            )

        if hx_request:
            return _render_events_partial(request)
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"status": "replayed", "event_id": event_id},
        )

    @application.post("/demo/trigger", response_model=None)
    async def demo_trigger(
        request: Request,
        scenario: Annotated[str, Query()] = "shopify",
        hx_request: Annotated[str | None, Header(alias="HX-Request")] = None,
    ) -> HTMLResponse | JSONResponse:
        """Enqueue a realistic demo webhook scenario (shopify, stripe, or duplicate)."""
        if scenario == "duplicate":
            recent = list_recent_events(resolved_settings.database_path, limit=1)
            if recent:
                target_ev = recent[0]
                event_id, _ = insert_event_idempotent(
                    resolved_settings.database_path,
                    idempotency_key=str(target_ev["idempotency_key"]),
                    source=str(target_ev["source"]),
                    payload_json=str(target_ev["payload_json"]),
                    max_retries=resolved_settings.max_retries,
                )
                if hx_request:
                    return _render_events_partial(request)
                return JSONResponse(
                    status_code=status.HTTP_200_OK,
                    content={"status": "duplicate_ignored", "event_id": event_id},
                )

        order_ref = uuid.uuid4().hex[:6]
        if scenario == "stripe":
            source = "stripe"
            sample_payload = {
                "source": "stripe",
                "event_id": f"evt_{order_ref}",
                "data": {
                    "customer_name": "Jordan Blake",
                    "email": f"jordan.{order_ref}@acme.io",
                    "amount": "299.00",
                    "currency": "USD",
                    "status": "succeeded",
                },
            }
        else:
            source = "shopify"
            sample_payload = {
                "source": "shopify",
                "event_id": f"ord-{order_ref}",
                "data": {
                    "customer_name": "Alex Rivera",
                    "email": f"alex.{order_ref}@example.com",
                    "amount": "149.00",
                    "currency": "USD",
                    "status": "paid",
                },
            }

        idempotency_key = hashlib.sha256(
            f"{source}:{sample_payload['event_id']}".encode("utf-8")
        ).hexdigest()
        event_id, _ = insert_event_idempotent(
            resolved_settings.database_path,
            idempotency_key=idempotency_key,
            source=source,
            payload_json=json.dumps(sample_payload, separators=(",", ":"), sort_keys=True),
            max_retries=resolved_settings.max_retries,
        )

        if hx_request:
            return _render_events_partial(request)
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={"status": "accepted", "event_id": event_id},
        )

    @application.post("/demo/toggle-failure", response_class=HTMLResponse)
    async def demo_toggle_failure() -> HTMLResponse:
        """Toggle simulated downstream outage mode for live demos."""
        resolved_settings.simulate_failure = not resolved_settings.simulate_failure
        is_on = resolved_settings.simulate_failure
        btn_classes = (
            "border-rose-500/60 bg-rose-500/15 text-rose-300 hover:bg-rose-500/25"
            if is_on
            else "border-slate-700 bg-slate-900 text-slate-300 hover:bg-slate-800"
        )
        dot_classes = "bg-rose-400 animate-pulse" if is_on else "bg-slate-500"
        label = "ON" if is_on else "OFF"

        return HTMLResponse(
            content=(
                f'<button id="outage-toggle-btn" '
                f'hx-post="/demo/toggle-failure" '
                f'hx-target="#outage-toggle-btn" '
                f'hx-swap="outerHTML" '
                f'class="inline-flex items-center gap-2 rounded-lg border px-3 py-1.5 text-xs font-medium transition {btn_classes}">'
                f'<span class="h-2 w-2 rounded-full {dot_classes}"></span>'
                f"Simulate Outage: {label}"
                f"</button>"
            )
        )

    return application


app = create_app()
