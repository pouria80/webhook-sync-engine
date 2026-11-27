# webhook-sync-engine

**Self-Hosted Python Webhook & Order Sync Engine — Replace $50–$200/mo Zapier/Make workflows with a reliable Dockerized FastAPI service.**

Built for small stores, indie SaaS founders, and automation engineers who want deterministic webhook delivery without heavy message brokers (no Celery, no RabbitMQ, no Redis required).

---

## Architecture

```mermaid
flowchart LR
    Source["Shopify / WooCommerce / Stripe / Forms"] -->|"POST /webhooks/ingest + X-API-Key"| API["FastAPI Ingestion API"]
    API -->|"SHA-256 / X-Idempotency-Key"| DB[("SQLite (WAL)")]
    Worker["Async Retry Worker (Exponential Backoff)"] -->|"Poll PENDING & Due RETRYING"| DB
    Worker -->|"Instant Alert"| TG["Telegram Bot API"]
    Worker -->|"Append Row"| GS["Google Sheets API"]
    Worker -->|"Exhausted Retries"| DLQ["Dead-Letter Queue"]
    UI["HTMX Live Ops Dashboard (GET /)"] -->|"Inspect & 1-Click Replay"| DB
```

---

## Core Guarantees

- **Deterministic Idempotency:** Every incoming webhook requires `X-Idempotency-Key` or derives a `SHA-256` key from `source:event_id`. Duplicate deliveries return `200 OK` (`duplicate_ignored`) without creating duplicate rows or alerts.
- **Exponential Backoff Retry Queue:** Transient downstream failures move events to `RETRYING` with configurable backoff delays (`5s, 15s, 45s` by default).
- **Per-Target Delivery Tracking:** Delivery outcomes are recorded per target in `delivery_logs`. If Telegram succeeds and Google Sheets rate-limits, retries only re-run Google Sheets.
- **Dead-Letter Queue & 1-Click Replay:** Exhausted events move to `DEAD_LETTER` with the exact `last_error` preserved and can be replayed from the Live Ops Dashboard (`POST /events/{id}/replay`).

---

## Quickstart (Docker)

1. **Create your `.env` file:**
   ```bash
   cp .env.example .env
   ```
   *(By default, `TELEGRAM_DRY_RUN=true` and `SHEETS_DRY_RUN=true` so you can test and demo immediately with zero external credentials.)*

2. **Start the service:**
   ```bash
   docker compose up -d --build
   ```

3. **Seed realistic demo events:**
   ```bash
   python scripts/seed_demo.py
   ```

4. **Open the Live Ops Dashboard:**
   Visit `http://localhost:8000`

---

## Local Development & Tests

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload
```

Run the test suite:

```bash
pytest -v
```

---

## Screenshots & Live Demo

### Live Ops Workbench & Event Inspector
![Live Ops Workbench](docs/Screenshot%202026-11-27%20010407.png)

![Event Inspector & Previews](docs/Screenshot%202026-11-27%20010443.png)

### Telegram Bot Live Alerts & CSV Report
![Telegram Bot Alerts](docs/Screenshot%202026-11-27%20010506.png)

![Telegram CSV & Ops Digest](docs/Screenshot%202026-11-27%20010546.png)

### Demo Walkthrough Video
- **[Watch Full Walkthrough (`webhook-sync-engine.mp4`)](https://github.com/pouria80/webhook-sync-engine/releases/tag/v1.0.0)**
