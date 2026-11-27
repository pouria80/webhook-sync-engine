"""SQLite persistence layer for events and delivery logs."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterator

from app.models import EventStatus


def utc_now_iso() -> str:
    """Return the current UTC timestamp as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()


def init_db(db_path: str | Path) -> None:
    """Initialize SQLite schema and WAL mode if not already present."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path, timeout=10.0) as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idempotency_key TEXT NOT NULL UNIQUE,
                source TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                retry_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                duplicate_count INTEGER NOT NULL DEFAULT 0,
                signature_verified INTEGER NOT NULL DEFAULT 0,
                next_retry_at TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_events_status_next_retry
                ON events (status, next_retry_at);

            CREATE TABLE IF NOT EXISTS delivery_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id INTEGER NOT NULL,
                target TEXT NOT NULL,
                status TEXT NOT NULL,
                response_code INTEGER,
                duration_ms INTEGER,
                error_message TEXT,
                created_at TEXT NOT NULL,
                FOREIGN KEY (event_id) REFERENCES events(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_delivery_logs_event_id
                ON delivery_logs (event_id);
            """
        )
        for alter_sql in (
            "ALTER TABLE events ADD COLUMN duplicate_count INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE events ADD COLUMN signature_verified INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE delivery_logs ADD COLUMN duration_ms INTEGER",
        ):
            try:
                conn.execute(alter_sql)
            except sqlite3.OperationalError:
                pass
        conn.commit()


@contextmanager
def get_connection(db_path: str | Path) -> Iterator[sqlite3.Connection]:
    """Yield a configured SQLite connection and close it on exit."""
    conn = sqlite3.connect(Path(db_path), timeout=10.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON;")
    try:
        yield conn
    finally:
        conn.close()


def insert_event_idempotent(
    db_path: str | Path,
    *,
    idempotency_key: str,
    source: str,
    payload_json: str,
    max_retries: int,
    signature_verified: bool = False,
) -> tuple[int, bool]:
    """Insert a new PENDING event or return the existing event ID if duplicated.

    Returns:
        (event_id, created) where created is True for a new row and False for a duplicate.
    """
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        existing = conn.execute(
            "SELECT id FROM events WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        if existing is not None:
            existing_id = int(existing["id"])
            conn.execute(
                "UPDATE events SET duplicate_count = duplicate_count + 1, updated_at = ? WHERE id = ?",
                (now, existing_id),
            )
            conn.commit()
            return existing_id, False

        try:
            cursor = conn.execute(
                """
                INSERT INTO events (
                    idempotency_key, source, payload_json, status,
                    retry_count, max_retries, signature_verified, next_retry_at, last_error,
                    created_at, updated_at
                )
                VALUES (?, ?, ?, ?, 0, ?, ?, NULL, NULL, ?, ?)
                """,
                (
                    idempotency_key,
                    source,
                    payload_json,
                    EventStatus.PENDING.value,
                    max_retries,
                    1 if signature_verified else 0,
                    now,
                    now,
                ),
            )
            conn.commit()
            return int(cursor.lastrowid), True
        except sqlite3.IntegrityError:
            row = conn.execute(
                "SELECT id FROM events WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if row is None:
                raise
            return int(row["id"]), False


def fetch_due_events(
    db_path: str | Path,
    *,
    now_iso: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Return PENDING events and due RETRYING events ordered by creation time."""
    cutoff = now_iso or utc_now_iso()
    with get_connection(db_path) as conn:
        rows = conn.execute(
            """
            SELECT *
            FROM events
            WHERE status = ?
               OR (status = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?)
            ORDER BY created_at ASC, id ASC
            LIMIT ?
            """,
            (
                EventStatus.PENDING.value,
                EventStatus.RETRYING.value,
                cutoff,
                limit,
            ),
        ).fetchall()
        return [dict(row) for row in rows]


def mark_event_processing(db_path: str | Path, event_id: int) -> bool:
    """Transition an event to PROCESSING if it is currently PENDING or RETRYING."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        cursor = conn.execute(
            """
            UPDATE events
            SET status = ?, updated_at = ?
            WHERE id = ? AND status IN (?, ?)
            """,
            (
                EventStatus.PROCESSING.value,
                now,
                event_id,
                EventStatus.PENDING.value,
                EventStatus.RETRYING.value,
            ),
        )
        conn.commit()
        return cursor.rowcount > 0


def mark_event_succeeded(db_path: str | Path, event_id: int) -> None:
    """Mark an event as SUCCEEDED and clear any pending retry schedule."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE events
            SET status = ?, next_retry_at = NULL, last_error = NULL, updated_at = ?
            WHERE id = ?
            """,
            (EventStatus.SUCCEEDED.value, now, event_id),
        )
        conn.commit()


def mark_event_retrying(
    db_path: str | Path,
    *,
    event_id: int,
    retry_count: int,
    next_retry_at: str,
    last_error: str,
) -> None:
    """Schedule an event for a future retry attempt."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE events
            SET status = ?, retry_count = ?, next_retry_at = ?, last_error = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                EventStatus.RETRYING.value,
                retry_count,
                next_retry_at,
                last_error,
                now,
                event_id,
            ),
        )
        conn.commit()


def mark_event_dead_letter(
    db_path: str | Path,
    *,
    event_id: int,
    last_error: str,
) -> None:
    """Move an exhausted event to DEAD_LETTER."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE events
            SET status = ?, next_retry_at = NULL, last_error = ?, updated_at = ?
            WHERE id = ?
            """,
            (EventStatus.DEAD_LETTER.value, last_error, now, event_id),
        )
        conn.commit()


def record_delivery_log(
    db_path: str | Path,
    *,
    event_id: int,
    target: str,
    status: str,
    response_code: int | None = None,
    duration_ms: int | None = None,
    error_message: str | None = None,
) -> int:
    """Insert an audit entry into delivery_logs."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        cursor = conn.execute(
            """
            INSERT INTO delivery_logs (
                event_id, target, status, response_code, duration_ms, error_message, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (event_id, target, status, response_code, duration_ms, error_message, now),
        )
        conn.commit()
        return int(cursor.lastrowid)


def get_event_by_id(db_path: str | Path, event_id: int) -> dict[str, Any] | None:
    """Fetch a single event row by ID."""
    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT * FROM events WHERE id = ?",
            (event_id,),
        ).fetchone()
        return dict(row) if row is not None else None


def get_delivery_logs(db_path: str | Path, event_id: int) -> list[dict[str, Any]]:
    """Fetch all delivery logs for a given event."""
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM delivery_logs WHERE event_id = ? ORDER BY id ASC",
            (event_id,),
        ).fetchall()
        return [dict(row) for row in rows]


def get_succeeded_targets(db_path: str | Path, event_id: int) -> set[str]:
    """Return the set of delivery targets that have already succeeded for an event."""
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT DISTINCT target FROM delivery_logs WHERE event_id = ? AND status = 'SUCCEEDED'",
            (event_id,),
        ).fetchall()
        return {str(row["target"]) for row in rows}


def _enrich_event_row(row: sqlite3.Row) -> dict[str, Any]:
    """Convert an events row into a dict with parsed customer/order summary fields."""
    item = dict(row)
    try:
        payload = json.loads(item.get("payload_json") or "{}")
    except json.JSONDecodeError:
        payload = {}
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    item["customer_name"] = str(data.get("customer_name") or data.get("customer") or "—")
    item["customer_email"] = str(data.get("email") or "")
    item["amount"] = str(data.get("amount") or data.get("total") or "0.00")
    item["currency"] = str(data.get("currency") or "USD")
    item["target_statuses"] = {}
    return item


def list_recent_events(
    db_path: str | Path,
    limit: int = 50,
    status_filter: str | None = None,
    search_query: str | None = None,
) -> list[dict[str, Any]]:
    """Return recent webhook events enriched with business fields and per-target statuses."""
    clauses: list[str] = []
    params: list[Any] = []

    if status_filter and status_filter in {s.value for s in EventStatus}:
        clauses.append("status = ?")
        params.append(status_filter)

    if search_query and search_query.strip():
        like = f"%{search_query.strip()}%"
        clauses.append(
            "(source LIKE ? OR idempotency_key LIKE ? OR payload_json LIKE ? OR COALESCE(last_error, '') LIKE ?)"
        )
        params.extend([like, like, like, like])

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)

    with get_connection(db_path) as conn:
        rows = conn.execute(
            f"SELECT * FROM events {where_sql} ORDER BY id DESC LIMIT ?",
            params,
        ).fetchall()

        events = [_enrich_event_row(row) for row in rows]
        if not events:
            return events

        event_ids = [ev["id"] for ev in events]
        placeholders = ",".join("?" for _ in event_ids)
        log_rows = conn.execute(
            f"""
            SELECT event_id, target, status
            FROM delivery_logs
            WHERE event_id IN ({placeholders})
            ORDER BY id ASC
            """,
            event_ids,
        ).fetchall()

        by_event: dict[int, dict[str, str]] = {}
        for log in log_rows:
            eid = int(log["event_id"])
            by_event.setdefault(eid, {})[str(log["target"])] = str(log["status"])

        for ev in events:
            ev["target_statuses"] = by_event.get(int(ev["id"]), {})

        return events


def get_kpi_counts(db_path: str | Path) -> dict[str, int]:
    """Return aggregate event counts and ROI metrics for the dashboard."""
    counts = {
        "total": 0,
        "succeeded": 0,
        "retrying": 0,
        "dead_letter": 0,
        "pending": 0,
        "duplicates_blocked": 0,
        "auto_recovered": 0,
        "avg_latency_ms": 0,
    }
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM events GROUP BY status"
        ).fetchall()
        for row in rows:
            cnt = int(row["cnt"])
            counts["total"] += cnt
            status_val = str(row["status"])
            if status_val == EventStatus.SUCCEEDED.value:
                counts["succeeded"] = cnt
            elif status_val == EventStatus.RETRYING.value:
                counts["retrying"] = cnt
            elif status_val == EventStatus.DEAD_LETTER.value:
                counts["dead_letter"] = cnt
            elif status_val in (EventStatus.PENDING.value, EventStatus.PROCESSING.value):
                counts["pending"] += cnt

        agg = conn.execute(
            """
            SELECT
                COALESCE(SUM(duplicate_count), 0) AS dup_sum,
                SUM(CASE WHEN status = ? AND retry_count > 0 THEN 1 ELSE 0 END) AS recovered_cnt
            FROM events
            """,
            (EventStatus.SUCCEEDED.value,),
        ).fetchone()
        if agg is not None:
            counts["duplicates_blocked"] = int(agg["dup_sum"] or 0)
            counts["auto_recovered"] = int(agg["recovered_cnt"] or 0)

        lat = conn.execute(
            "SELECT AVG(duration_ms) AS avg_ms FROM delivery_logs WHERE duration_ms IS NOT NULL"
        ).fetchone()
        if lat is not None and lat["avg_ms"] is not None:
            counts["avg_latency_ms"] = round(float(lat["avg_ms"]))
    return counts


def replay_all_failed(db_path: str | Path) -> int:
    """Reset all DEAD_LETTER and RETRYING events back to PENDING."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        cursor = conn.execute(
            """
            UPDATE events
            SET status = ?, retry_count = 0, next_retry_at = NULL, last_error = NULL, updated_at = ?
            WHERE status IN (?, ?)
            """,
            (
                EventStatus.PENDING.value,
                now,
                EventStatus.DEAD_LETTER.value,
                EventStatus.RETRYING.value,
            ),
        )
        conn.commit()
        return int(cursor.rowcount)


def replay_event(db_path: str | Path, event_id: int) -> str:
    """Reset a DEAD_LETTER or RETRYING event back to PENDING for replay."""
    now = utc_now_iso()
    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT status FROM events WHERE id = ?",
            (event_id,),
        ).fetchone()
        if row is None:
            return "not_found"
        if str(row["status"]) not in (
            EventStatus.DEAD_LETTER.value,
            EventStatus.RETRYING.value,
        ):
            return "invalid_state"

        conn.execute(
            """
            UPDATE events
            SET status = ?, retry_count = 0, next_retry_at = NULL, last_error = NULL, updated_at = ?
            WHERE id = ?
            """,
            (EventStatus.PENDING.value, now, event_id),
        )
        conn.commit()
        return "replayed"
