"""Seed realistic e-commerce & lead webhooks against a running webhook-sync-engine."""

import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import sys
import time

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from app.database import mark_event_dead_letter, record_delivery_log  # noqa: E402


SAMPLE_EVENTS = [
    {
        "source": "shopify",
        "event_id": "ord-10421",
        "data": {
            "customer_name": "Maya Lin",
            "email": "maya.lin@example.com",
            "amount": "129.00",
            "currency": "USD",
            "status": "paid",
        },
    },
    {
        "source": "woocommerce",
        "event_id": "wc-8831",
        "data": {
            "customer_name": "Liam O'Connor",
            "email": "liam@northcraft.io",
            "amount": "249.50",
            "currency": "USD",
            "status": "processing",
        },
    },
    {
        "source": "stripe",
        "event_id": "evt_3Qx91a",
        "data": {
            "customer_name": "Noah Patel",
            "email": "noah@cloudstudio.dev",
            "amount": "79.00",
            "currency": "USD",
            "status": "succeeded",
        },
    },
    {
        "source": "typeform",
        "event_id": "lead-5502",
        "data": {
            "customer_name": "Elena Rostova",
            "email": "elena@rostova.design",
            "amount": "0.00",
            "currency": "USD",
            "status": "qualified_lead",
        },
    },
    {
        "source": "shopify",
        "event_id": "ord-10422",
        "data": {
            "customer_name": "Carlos Mendez",
            "email": "carlos@verdecoffee.co",
            "amount": "64.00",
            "currency": "USD",
            "status": "paid",
        },
    },
    {
        "source": "stripe",
        "event_id": "evt_3Qx92b",
        "data": {
            "customer_name": "Hannah Kim",
            "email": "hannah@lumina.app",
            "amount": "199.00",
            "currency": "USD",
            "status": "succeeded",
        },
    },
]


def run_seed(base_url: str, api_key: str, db_path: str) -> None:
    """Send demo webhooks including duplicate, transient recovery, and dead-letter."""
    headers = {"X-API-Key": api_key}
    with httpx.Client(base_url=base_url, timeout=10.0) as client:
        health = client.get("/health")
        health.raise_for_status()
        print(f"[ok] Health check passed at {base_url}")

        # 1. Send 6 normal webhooks (first 2 signed with HMAC-SHA256)
        for idx, payload in enumerate(SAMPLE_EVENTS):
            raw_body = json.dumps(payload).encode("utf-8")
            req_headers = {**headers, "Content-Type": "application/json"}
            if idx < 2:
                sig = hmac.new(api_key.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
                req_headers["X-Webhook-Signature"] = f"sha256={sig}"
            resp = client.post("/webhooks/ingest", headers=req_headers, content=raw_body)
            print(f"[ingest] {payload['source']}:{payload['event_id']} -> {resp.status_code} {resp.json()['status']}")

        # 2. Send 2 duplicate webhooks (idempotency check)
        for dup_payload in (SAMPLE_EVENTS[0], SAMPLE_EVENTS[2]):
            dup_resp = client.post("/webhooks/ingest", headers=headers, json=dup_payload)
            print(f"[duplicate] {dup_payload['source']}:{dup_payload['event_id']} -> {dup_resp.status_code} {dup_resp.json()['status']}")

        # 3. Simulate outage -> send 1 transient failure + 1 dead-letter event
        client.post("/demo/toggle-failure")
        print("[outage] Simulate Outage turned ON")

        transient_payload = {
            "source": "shopify",
            "event_id": "ord-10423-retry",
            "data": {
                "customer_name": "Ava Chen",
                "email": "ava@pixelware.co",
                "amount": "310.00",
                "currency": "USD",
                "status": "paid",
            },
        }
        tr_resp = client.post("/webhooks/ingest", headers=headers, json=transient_payload)
        print(f"[transient] {transient_payload['event_id']} -> {tr_resp.status_code} {tr_resp.json()['status']}")

        dlq_payload = {
            "source": "woocommerce",
            "event_id": "wc-8832-dlq",
            "data": {
                "customer_name": "Marcus Vance",
                "email": "marcus@vanceops.com",
                "amount": "540.00",
                "currency": "USD",
                "status": "failed_sync",
            },
        }
        dlq_resp = client.post("/webhooks/ingest", headers=headers, json=dlq_payload)
        dlq_event_id = dlq_resp.json()["event_id"]
        print(f"[dead-letter] {dlq_payload['event_id']} (id={dlq_event_id}) -> {dlq_resp.status_code}")

        # Wait briefly so worker picks up both under outage, then recover outage
        time.sleep(2.5)
        client.post("/demo/toggle-failure")
        print("[outage] Simulate Outage turned OFF (transient event will recover on retry)")

        # Fast-forward the DLQ demo event if SQLite file is accessible locally
        resolved_db = Path(db_path)
        if resolved_db.exists():
            record_delivery_log(
                resolved_db,
                event_id=dlq_event_id,
                target="telegram",
                status="SUCCEEDED",
                response_code=200,
            )
            record_delivery_log(
                resolved_db,
                event_id=dlq_event_id,
                target="google_sheets",
                status="FAILED",
                response_code=429,
                error_message="Google Sheets API 429 Rate Limit Exceeded",
            )
            mark_event_dead_letter(
                resolved_db,
                event_id=dlq_event_id,
                last_error="google_sheets: 429 Rate Limit Exceeded (max retries exhausted)",
            )
            print(f"[dead-letter] Marked event #{dlq_event_id} as partial-failure DEAD_LETTER for demo")

        # Wait for the transient event to recover on its 5s retry
        time.sleep(6.0)
        print("[done] Demo seeding complete. Open http://localhost:8000 to view the Live Ops Dashboard.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed demo webhooks into webhook-sync-engine.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="Running server URL")
    parser.add_argument(
        "--api-key",
        default=os.getenv("WEBHOOK_API_KEY", "change-me-super-secret"),
        help="X-API-Key header value",
    )
    parser.add_argument(
        "--db-path",
        default=os.getenv("DATABASE_PATH", "./data/sync_engine.db"),
        help="Local SQLite path for fast-forwarding the demo DLQ event",
    )
    args = parser.parse_args()
    run_seed(args.base_url, args.api_key, args.db_path)


if __name__ == "__main__":
    main()
