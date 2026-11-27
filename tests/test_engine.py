"""Phase 1 tests for auth, idempotency, retry backoff, and dead-letter transitions."""

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
from pathlib import Path
import time

from fastapi.testclient import TestClient
import httpx

from app.config import Settings
from app.connectors import BaseConnector, DeliveryResult, TelegramConnector
from app.connectors.telegram import send_telegram_document
from app.database import (
    get_delivery_logs,
    get_event_by_id,
    get_kpi_counts,
    init_db,
    insert_event_idempotent,
    mark_event_dead_letter,
)
from app.main import create_app
from app.models import DeliveryTarget, EventStatus
from app.worker import RetryWorker


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {
        "webhook_api_key": "test-secret-key",
        "database_path": str(tmp_path / "test_sync.db"),
        "retry_delays_seconds": "5,15,45",
        "max_retries": 3,
        "worker_poll_interval_seconds": 0.05,
        "telegram_dry_run": True,
        "telegram_bot_token": "",
        "telegram_chat_id": "",
        "sheets_dry_run": True,
        "google_credentials_file": "",
        "simulate_failure": False,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def test_health_and_auth_rejection(tmp_path: Path) -> None:
    app = create_app(_make_settings(tmp_path))
    with TestClient(app) as client:
        health_resp = client.get("/health")
        assert health_resp.status_code == 200
        assert health_resp.json() == {"status": "ok"}

        missing_key = client.post(
            "/webhooks/ingest",
            json={"source": "shopify", "event_id": "ord-1"},
        )
        assert missing_key.status_code == 401

        wrong_key = client.post(
            "/webhooks/ingest",
            headers={"X-API-Key": "wrong-key"},
            json={"source": "shopify", "event_id": "ord-1"},
        )
        assert wrong_key.status_code == 401


def test_missing_idempotency_key_and_event_id_rejected(tmp_path: Path) -> None:
    app = create_app(_make_settings(tmp_path))
    with TestClient(app) as client:
        resp = client.post(
            "/webhooks/ingest",
            headers={"X-API-Key": "test-secret-key"},
            json={"source": "shopify", "data": {"amount": 49.0}},
        )
        assert resp.status_code == 422


def test_idempotency_header_and_derived_key_deduplication(tmp_path: Path) -> None:
    app = create_app(_make_settings(tmp_path))
    headers = {"X-API-Key": "test-secret-key"}

    with TestClient(app) as client:
        # 1. Explicit X-Idempotency-Key
        r1 = client.post(
            "/webhooks/ingest",
            headers={**headers, "X-Idempotency-Key": "custom-key-123"},
            json={"source": "woocommerce", "data": {"order": 1001}},
        )
        assert r1.status_code == 202
        body1 = r1.json()
        assert body1["status"] == "accepted"
        assert body1["idempotency_key"] == "custom-key-123"

        r2 = client.post(
            "/webhooks/ingest",
            headers={**headers, "X-Idempotency-Key": "custom-key-123"},
            json={"source": "woocommerce", "data": {"order": 1001}},
        )
        assert r2.status_code == 200
        body2 = r2.json()
        assert body2["status"] == "duplicate_ignored"
        assert body2["event_id"] == body1["event_id"]

        # 2. Derived SHA-256(source:event_id)
        r3 = client.post(
            "/webhooks/ingest",
            headers=headers,
            json={"source": "shopify", "event_id": "shp-999"},
        )
        assert r3.status_code == 202
        body3 = r3.json()
        assert body3["status"] == "accepted"
        assert len(body3["idempotency_key"]) == 64

        r4 = client.post(
            "/webhooks/ingest",
            headers=headers,
            json={"source": "shopify", "event_id": "shp-999"},
        )
        assert r4.status_code == 200
        body4 = r4.json()
        assert body4["status"] == "duplicate_ignored"
        assert body4["event_id"] == body3["event_id"]


def test_retry_exponential_backoff_to_dead_letter(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    init_db(settings.database_path)

    event_id, created = insert_event_idempotent(
        settings.database_path,
        idempotency_key="retry-dlq-1",
        source="shopify",
        payload_json='{"source":"shopify","event_id":"1"}',
        max_retries=3,
    )
    assert created is True

    async def always_fail(event: dict, cfg: Settings) -> None:
        raise RuntimeError("Downstream 503 Service Unavailable")

    worker = RetryWorker(settings, dispatch_fn=always_fail)
    t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Attempt 0 (initial) -> fails -> RETRYING, retry_count=1, +5s
    assert asyncio.run(worker.process_once(now=t0)) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev is not None
    assert ev["status"] == EventStatus.RETRYING.value
    assert ev["retry_count"] == 1
    assert ev["next_retry_at"] == (t0 + timedelta(seconds=5)).isoformat()
    assert "503 Service Unavailable" in ev["last_error"]

    # Too early (+4s): should not be picked up
    assert asyncio.run(worker.process_once(now=t0 + timedelta(seconds=4))) == 0

    # Retry 1 (+5s) -> fails -> RETRYING, retry_count=2, +15s
    t1 = t0 + timedelta(seconds=5)
    assert asyncio.run(worker.process_once(now=t1)) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.RETRYING.value
    assert ev["retry_count"] == 2
    assert ev["next_retry_at"] == (t1 + timedelta(seconds=15)).isoformat()

    # Retry 2 (+15s) -> fails -> RETRYING, retry_count=3, +45s
    t2 = t1 + timedelta(seconds=15)
    assert asyncio.run(worker.process_once(now=t2)) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.RETRYING.value
    assert ev["retry_count"] == 3
    assert ev["next_retry_at"] == (t2 + timedelta(seconds=45)).isoformat()

    # Retry 3 (+45s) -> fails -> DEAD_LETTER
    t3 = t2 + timedelta(seconds=45)
    assert asyncio.run(worker.process_once(now=t3)) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.DEAD_LETTER.value
    assert ev["next_retry_at"] is None
    assert "503 Service Unavailable" in ev["last_error"]

    # No longer picked up once in DEAD_LETTER
    assert asyncio.run(worker.process_once(now=t3 + timedelta(hours=1))) == 0

    logs = get_delivery_logs(settings.database_path, event_id)
    assert len(logs) == 4
    assert all(log["status"] == "FAILED" for log in logs)


def test_retry_recovers_to_succeeded(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    init_db(settings.database_path)

    event_id, _ = insert_event_idempotent(
        settings.database_path,
        idempotency_key="recover-1",
        source="stripe",
        payload_json='{"source":"stripe","event_id":"evt_1"}',
        max_retries=3,
    )

    attempts = {"count": 0}

    async def flaky_dispatch(event: dict, cfg: Settings) -> None:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise TimeoutError("Temporary timeout")

    worker = RetryWorker(settings, dispatch_fn=flaky_dispatch)
    t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    assert asyncio.run(worker.process_once(now=t0)) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.RETRYING.value

    assert asyncio.run(worker.process_once(now=t0 + timedelta(seconds=5))) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.SUCCEEDED.value
    assert ev["next_retry_at"] is None
    assert ev["last_error"] is None


def test_lifespan_worker_processes_ingested_event(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)

    with TestClient(app) as client:
        resp = client.post(
            "/webhooks/ingest",
            headers={"X-API-Key": "test-secret-key"},
            json={"source": "shopify", "event_id": "live-1", "data": {"total": 120}},
        )
        assert resp.status_code == 202
        event_id = resp.json()["event_id"]

        deadline = time.monotonic() + 2.0
        ev = None
        while time.monotonic() < deadline:
            ev = get_event_by_id(settings.database_path, event_id)
            if ev and ev["status"] == EventStatus.SUCCEEDED.value:
                break
            time.sleep(0.05)

        assert ev is not None
        assert ev["status"] == EventStatus.SUCCEEDED.value
        logs = get_delivery_logs(settings.database_path, event_id)
        assert len(logs) == 2
        assert {log["target"] for log in logs} == {
            DeliveryTarget.TELEGRAM.value,
            DeliveryTarget.GOOGLE_SHEETS.value,
        }
        assert all(log["status"] == "SUCCEEDED" for log in logs)


def test_partial_connector_failure_retries_only_failed_target(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    init_db(settings.database_path)
    event_id, _ = insert_event_idempotent(
        settings.database_path,
        idempotency_key="partial-1",
        source="shopify",
        payload_json='{"source":"shopify","event_id":"p1","data":{"amount":"50"}}',
        max_retries=3,
    )

    calls = {"telegram": 0, "google_sheets": 0}

    class StubTelegram(BaseConnector):
        target_name = DeliveryTarget.TELEGRAM.value

        async def send(self, event: dict, payload: dict) -> DeliveryResult:
            calls["telegram"] += 1
            return DeliveryResult(target=self.target_name, succeeded=True, response_code=200)

    class FlakySheets(BaseConnector):
        target_name = DeliveryTarget.GOOGLE_SHEETS.value

        async def send(self, event: dict, payload: dict) -> DeliveryResult:
            calls["google_sheets"] += 1
            if calls["google_sheets"] == 1:
                return DeliveryResult(
                    target=self.target_name,
                    succeeded=False,
                    response_code=429,
                    error_message="Rate limited",
                )
            return DeliveryResult(target=self.target_name, succeeded=True, response_code=200)

    worker = RetryWorker(settings, connectors=[StubTelegram(), FlakySheets()])
    t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # First run: Telegram succeeds, Sheets fails -> RETRYING
    assert asyncio.run(worker.process_once(now=t0)) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.RETRYING.value
    assert calls == {"telegram": 1, "google_sheets": 1}

    # Retry run: Telegram is skipped (already succeeded), Sheets succeeds
    assert asyncio.run(worker.process_once(now=t0 + timedelta(seconds=5))) == 1
    ev = get_event_by_id(settings.database_path, event_id)
    assert ev["status"] == EventStatus.SUCCEEDED.value
    assert calls == {"telegram": 1, "google_sheets": 2}


def test_telegram_connector_live_http_mock(tmp_path: Path) -> None:
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["body"] = request.content.decode("utf-8")
        return httpx.Response(200, json={"ok": True})

    settings = _make_settings(
        tmp_path,
        telegram_dry_run=False,
        telegram_bot_token="123:ABC",
        telegram_chat_id="-100999",
    )

    async def _run() -> DeliveryResult:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            connector = TelegramConnector(settings, client=client)
            return await connector.send(
                {"id": 7, "source": "shopify"},
                {
                    "source": "shopify",
                    "event_id": "ord-77",
                    "data": {"customer_name": "Sara", "email": "sara@example.com", "amount": "89.00"},
                },
            )

    result = asyncio.run(_run())
    assert result.succeeded is True
    assert result.response_code == 200
    assert "bot123:ABC/sendMessage" in captured["url"]
    assert "Sara" in captured["body"]


def test_replay_dead_letter_event_and_errors(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)

    with TestClient(app) as client:
        assert client.post("/events/9999/replay").status_code == 404

        ev_id, _ = insert_event_idempotent(
            settings.database_path,
            idempotency_key="dlq-replay-1",
            source="woocommerce",
            payload_json='{"source":"woocommerce","event_id":"w-1"}',
            max_retries=3,
        )
        mark_event_dead_letter(
            settings.database_path,
            event_id=ev_id,
            last_error="Manual test DLQ",
        )

        replay_resp = client.post(f"/events/{ev_id}/replay")
        assert replay_resp.status_code == 200
        assert replay_resp.json()["status"] == "replayed"

        deadline = time.monotonic() + 2.0
        ev = None
        while time.monotonic() < deadline:
            ev = get_event_by_id(settings.database_path, ev_id)
            if ev and ev["status"] == EventStatus.SUCCEEDED.value:
                break
            time.sleep(0.05)

        assert ev is not None
        assert ev["status"] == EventStatus.SUCCEEDED.value

        # Cannot replay an already SUCCEEDED event
        assert client.post(f"/events/{ev_id}/replay").status_code == 409


def test_dashboard_and_demo_endpoints(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)

    with TestClient(app) as client:
        page = client.get("/")
        assert page.status_code == 200
        assert "webhook-sync-engine" in page.text
        assert 'hx-trigger="every 3s"' in page.text

        partial = client.get("/partials/events")
        assert partial.status_code == 200
        assert "Total Events" in partial.text

        trigger = client.post("/demo/trigger", headers={"HX-Request": "true"})
        assert trigger.status_code == 200
        assert "shopify" in trigger.text

        toggle_on = client.post("/demo/toggle-failure")
        assert toggle_on.status_code == 200
        assert "Simulate Outage: ON" in toggle_on.text

        toggle_off = client.post("/demo/toggle-failure")
        assert toggle_off.status_code == 200
        assert "Simulate Outage: OFF" in toggle_off.text


def test_inspector_filter_duplicates_and_replay_all(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)
    headers = {"X-API-Key": "test-secret-key"}

    with TestClient(app) as client:
        r1 = client.post(
            "/webhooks/ingest",
            headers=headers,
            json={
                "source": "shopify",
                "event_id": "insp-1",
                "data": {"customer_name": "Sara Lee", "amount": "99.00", "email": "sara@test.io"},
            },
        )
        assert r1.status_code == 202
        ev_id = r1.json()["event_id"]

        # Duplicate increments duplicates_blocked KPI
        r_dup = client.post(
            "/webhooks/ingest",
            headers=headers,
            json={"source": "shopify", "event_id": "insp-1"},
        )
        assert r_dup.status_code == 200
        assert get_kpi_counts(settings.database_path)["duplicates_blocked"] == 1

        # Inspector returns payload, telegram preview, and sheets row preview
        insp = client.get(f"/events/{ev_id}/inspect")
        assert insp.status_code == 200
        assert "Telegram Alert Preview" in insp.text
        assert "Sara Lee" in insp.text
        assert client.get("/events/99999/inspect").status_code == 404

        # Filter + Replay All Failed
        dlq_id, _ = insert_event_idempotent(
            settings.database_path,
            idempotency_key="dlq-bulk-1",
            source="stripe",
            payload_json='{"source":"stripe","event_id":"b1"}',
            max_retries=3,
        )
        mark_event_dead_letter(settings.database_path, event_id=dlq_id, last_error="Outage")

        filtered = client.get("/partials/events?status=DEAD_LETTER")
        assert filtered.status_code == 200
        assert "dlq-bulk-1" in filtered.text

        replay_all = client.post("/events/replay-all")
        assert replay_all.status_code == 200
        assert replay_all.json()["count"] == 1


def test_hmac_signature_csv_export_and_playground(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)

    with TestClient(app) as client:
        raw_body = json.dumps({"source": "shopify", "event_id": "hmac-1", "data": {"amount": "42.00"}}).encode("utf-8")
        good_sig = hmac.new(b"test-secret-key", raw_body, hashlib.sha256).hexdigest()

        # Invalid HMAC rejected with 401
        bad_resp = client.post(
            "/webhooks/ingest",
            headers={
                "X-API-Key": "test-secret-key",
                "X-Webhook-Signature": "sha256=deadbeef",
                "Content-Type": "application/json",
            },
            content=raw_body,
        )
        assert bad_resp.status_code == 401

        # Valid HMAC accepted and marked signature_verified=1
        good_resp = client.post(
            "/webhooks/ingest",
            headers={
                "X-API-Key": "test-secret-key",
                "X-Webhook-Signature": f"sha256={good_sig}",
                "Content-Type": "application/json",
            },
            content=raw_body,
        )
        assert good_resp.status_code == 202
        ev_id = good_resp.json()["event_id"]
        ev = get_event_by_id(settings.database_path, ev_id)
        assert ev is not None
        assert ev["signature_verified"] == 1

        # Wait briefly for worker to record duration_ms
        time.sleep(0.2)
        logs = get_delivery_logs(settings.database_path, ev_id)
        assert len(logs) == 2
        assert all(log["duration_ms"] is not None and log["duration_ms"] >= 1 for log in logs)

        # Playground endpoint accepts custom JSON
        pg_resp = client.post(
            "/demo/playground",
            data={
                "payload_json": '{"source":"stripe","event_id":"pg-99","data":{"customer_name":"Leo","amount":"55.00"}}',
                "sign_hmac": "true",
            },
        )
        assert pg_resp.status_code == 202

        # CSV export returns downloadable CSV containing our events
        csv_resp = client.get("/events/export.csv")
        assert csv_resp.status_code == 200
        assert "text/csv" in csv_resp.headers["content-type"]
        assert "hmac-1" in csv_resp.text or "shopify" in csv_resp.text
        assert "Leo" in csv_resp.text


def test_telegram_ops_digest_report_endpoint(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)

    with TestClient(app) as client:
        dlq_id, _ = insert_event_idempotent(
            settings.database_path,
            idempotency_key="tg-rep-dlq",
            source="woocommerce",
            payload_json='{"source":"woocommerce","event_id":"rep-1"}',
            max_retries=3,
        )
        mark_event_dead_letter(settings.database_path, event_id=dlq_id, last_error="Sheets 429")

        json_resp = client.post("/reports/telegram")
        assert json_resp.status_code == 200
        body = json_resp.json()
        assert body["status"] == "sent"
        assert body["dry_run"] is True
        assert "Live Ops Report" in body["report"]
        assert "Sheets 429" in body["report"]

        htmx_resp = client.post("/reports/telegram", headers={"HX-Request": "true"})
        assert htmx_resp.status_code == 200
        assert "Telegram Ops Digest Report" in htmx_resp.text
        assert "Sheets 429" in htmx_resp.text


def test_export_csv_to_telegram_and_search_filter(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, worker_poll_interval_seconds=0.05)
    app = create_app(settings)
    headers = {"X-API-Key": "test-secret-key"}

    with TestClient(app) as client:
        client.post(
            "/webhooks/ingest",
            headers=headers,
            json={
                "source": "shopify",
                "event_id": "search-1",
                "data": {"customer_name": "Zara Noor", "amount": "210.00", "status": "paid"},
            },
        )
        client.post(
            "/webhooks/ingest",
            headers=headers,
            json={
                "source": "stripe",
                "event_id": "search-2",
                "data": {"customer_name": "Omar Farooq", "amount": "55.00", "status": "succeeded"},
            },
        )

        # Search filter matches Zara Noor only
        search_resp = client.get("/partials/events?q=Zara")
        assert search_resp.status_code == 200
        assert "Zara Noor" in search_resp.text
        assert "Omar Farooq" not in search_resp.text

        # Export CSV to Telegram endpoint (dry-run in test)
        exp_json = client.post("/events/export-telegram")
        assert exp_json.status_code == 200
        assert exp_json.json()["status"] == "sent"
        assert exp_json.json()["rows"] == 2

        exp_htmx = client.post("/events/export-telegram", headers={"HX-Request": "true"})
        assert exp_htmx.status_code == 200
        assert "CSV Report Sent to Telegram" in exp_htmx.text

    # Verify live sendDocument upload with httpx.MockTransport
    captured: dict = {}

    def doc_handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["body"] = request.content
        return httpx.Response(200, json={"ok": True})

    live_settings = _make_settings(
        tmp_path,
        telegram_dry_run=False,
        telegram_bot_token="123:ABC",
        telegram_chat_id="-100999",
    )

    async def _upload() -> DeliveryResult:
        async with httpx.AsyncClient(transport=httpx.MockTransport(doc_handler)) as client:
            return await send_telegram_document(
                live_settings,
                filename="test.csv",
                content_bytes=b"id,source\n1,shopify\n",
                caption="Test CSV",
                client=client,
            )

    res = asyncio.run(_upload())
    assert res.succeeded is True
    assert "bot123:ABC/sendDocument" in captured["url"]
    assert b"test.csv" in captured["body"]
