# Architecture Specification: `webhook-sync-engine`

## 1. Zero-Budget Stack
- **Web & API:** `FastAPI` + `uvicorn`
- **Database:** `SQLite` (zero external DB cost, single-file persistence via Docker volume)
- **HTTP Client:** `httpx` (async, timeouts, clean error capture)
- **Dashboard UI:** `Jinja2` + `HTMX` + `Tailwind CSS` (CDN, zero Node.js build step)
- **Connectors:**
  - `Telegram Bot API` (100% free via `@BotFather`)
  - `Google Sheets API` via `gspread` + Service Account JSON (free tier, no billing card required)
- **Packaging:** `Docker` + `docker-compose.yml`

---

## 2. Target Directory Structure
```text
webhook-sync-engine/
├── app/
│   ├── __init__.py
│   ├── main.py              # FastAPI app, lifespan worker, routes, dashboard
│   ├── config.py            # Pydantic settings from .env
│   ├── database.py          # SQLite connection, schema init, helper queries
│   ├── models.py            # Pydantic request/response schemas
│   ├── worker.py            # Async retry loop + exponential backoff
│   ├── connectors/
│   │   ├── __init__.py
│   │   ├── base.py
│   │   ├── telegram.py      # Telegram alert formatter & sender
│   │   └── sheets.py        # Google Sheets row appender
│   └── templates/
│       ├── index.html       # Main Live Ops Dashboard
│       └── partials/
│           └── events_table.html
├── scripts/
│   └── seed_demo.py         # Populates realistic demo events & failure/recovery
├── tests/
│   └── test_engine.py       # Pytest suite (auth, idempotency, retries, replay)
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## 3. Core Engineering Guarantees (Your Selling Points)
1. **Idempotency:** Every incoming webhook requires or derives an `idempotency_key`. Duplicate webhooks from Shopify/WooCommerce/Stripe never create duplicate rows or duplicate Telegram alerts.
2. **Exponential Backoff Retry Queue:** Transient network/API errors move the event to `RETRYING` with `next_retry_at = now + base_delay * (3 ** retry_count)`.
3. **Dead-Letter Queue + 1-Click Replay:** After `max_retries`, events move to `DEAD_LETTER` with the exact `last_error` saved, and can be replayed from the dashboard once the downstream API recovers.
4. **Zero Monthly SaaS Tax:** Runs on any `$4/mo` VPS or existing client server via `docker compose up -d`.
