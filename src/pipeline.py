"""
Walt Disney World Attraction Wait-Time ETL Pipeline & Analytics Exporter.

This script performs three main steps:
1. EXTRACT: Fetches live attraction data and schedule windows for all 4 Walt
   Disney World theme parks from the free ThemeParks.wiki v1 REST API with
   retry logic and error handling.
2. LOAD: Normalizes and stores parks, attractions, and timestamped wait-time
   snapshots (tagged as REGULAR or AFTER_HOURS per park) in SQLite3
   (data/wdw_waits.db), skipping closed parks with no operating attractions.
3. ANALYZE & EXPORT: Runs analytical SQL queries over REGULAR snapshots and
   exports a compact JSON file for GitHub Pages (docs/data/wdw_dashboard.json).

Zero external dependencies: Uses only the Python 3 standard library.
"""

import json
import logging
import sqlite3
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "data" / "wdw_waits.db"
JSON_OUTPUT_PATH = PROJECT_ROOT / "docs" / "data" / "wdw_dashboard.json"

EASTERN_TZ = ZoneInfo("America/New_York")

WDW_PARKS: List[Dict[str, str]] = [
    {
        "park_id": "75ea578a-adc8-4116-a54d-dccb60765ef9",
        "park_name": "Magic Kingdom",
        "short_name": "MK",
    },
    {
        "park_id": "47f90d2c-e191-4239-a466-5892ef59a88b",
        "park_name": "EPCOT",
        "short_name": "EP",
    },
    {
        "park_id": "288747d1-8b4f-4a64-867e-ea7c9b27bad8",
        "park_name": "Hollywood Studios",
        "short_name": "HS",
    },
    {
        "park_id": "1c84a229-8862-4648-9c71-378ddd2c7693",
        "park_name": "Animal Kingdom",
        "short_name": "AK",
    },
]

LIVE_API_URL = "https://api.themeparks.wiki/v1/entity/{entity_id}/live"
SCHEDULE_API_URL = "https://api.themeparks.wiki/v1/entity/{entity_id}/schedule"
REQUEST_TIMEOUT_SECONDS = 15
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 2


# ---------------------------------------------------------------------------
# Step 1: Extract (HTTP Client with Retries & Graceful Fallback)
# ---------------------------------------------------------------------------

def fetch_json_with_retries(url: str, label: str) -> Optional[Dict[str, Any]]:
    """
    Fetches JSON from ThemeParks.wiki with exponential backoff retries.
    Returns parsed JSON dictionary on success, or None if all retries fail.
    """
    headers = {
        "User-Agent": "WDW-WaitTimes-Portfolio-Pipeline/1.1 (Educational Project)",
        "Accept": "application/json",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.info("Fetching %s (Attempt %d/%d)...", label, attempt, MAX_RETRIES)
            req = urllib.request.Request(url, headers=headers, method="GET")

            with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                status_code = response.getcode()
                if status_code != 200:
                    raise urllib.error.HTTPError(
                        url, status_code, f"Unexpected HTTP status {status_code}", response.headers, None
                    )

                raw_body = response.read().decode("utf-8")
                data = json.loads(raw_body)
                logger.info("Successfully fetched %s.", label)
                return data

        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError) as exc:
            logger.warning("Attempt %d failed for %s: %s", attempt, label, exc)
            if attempt < MAX_RETRIES:
                sleep_duration = RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                logger.info("Waiting %d seconds before retrying...", sleep_duration)
                time.sleep(sleep_duration)
            else:
                logger.error("All %d attempts failed for %s.", MAX_RETRIES, label)

    return None


def parse_iso_timestamp(ts_str: Optional[str]) -> Optional[datetime]:
    """Parses ISO-8601 timestamps (including trailing 'Z') into timezone-aware datetimes."""
    if not ts_str or not isinstance(ts_str, str):
        return None
    try:
        normalized = ts_str.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def has_operating_attractions(live_payload: Dict[str, Any]) -> bool:
    """Returns True if at least one ATTRACTION in liveData has status OPERATING."""
    for item in live_payload.get("liveData", []):
        if item.get("entityType") == "ATTRACTION" and str(item.get("status", "")).upper() == "OPERATING":
            return True
    return False


def classify_park_session(
    schedule_payload: Optional[Dict[str, Any]],
    live_payload: Dict[str, Any],
    now_utc: datetime,
) -> Optional[str]:
    """
    Determines whether a park is currently in a 'REGULAR' operating window,
    an 'AFTER_HOURS' event/extra-hours window, or closed (returns None).
    """
    any_operating = has_operating_attractions(live_payload)
    entries = schedule_payload.get("schedule", []) if isinstance(schedule_payload, dict) else []

    in_regular_window = False
    in_after_hours_window = False

    for entry in entries:
        start_dt = parse_iso_timestamp(entry.get("openingTime"))
        end_dt = parse_iso_timestamp(entry.get("closingTime"))
        if not start_dt or not end_dt:
            continue

        if start_dt <= now_utc <= end_dt:
            entry_type = str(entry.get("type", "")).upper()
            description = str(entry.get("description", "")).lower()

            is_event_or_extra = (
                entry_type in {"TICKETED_EVENT", "EXTRA_HOURS", "PRIVATE_EVENT", "SPECIAL_EVENT"}
                or "party" in description
                or "jollywood" in description
                or "very merry" in description
                or "extended evening" in description
            )

            if is_event_or_extra:
                in_after_hours_window = True
            elif entry_type == "OPERATING":
                in_regular_window = True

    if in_regular_window:
        return "REGULAR"
    if in_after_hours_window:
        return "AFTER_HOURS"
    if any_operating:
        return "AFTER_HOURS"
    return None


# ---------------------------------------------------------------------------
# Step 2: Load (SQLite Schema Management & Normalization)
# ---------------------------------------------------------------------------

def init_database(conn: sqlite3.Connection) -> None:
    """
    Creates normalized relational tables and indexes if they do not exist,
    and safely adds session_type if upgrading an existing database.
    """
    cursor = conn.cursor()
    cursor.execute("PRAGMA foreign_keys = ON;")

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS parks (
            park_id TEXT PRIMARY KEY,
            park_name TEXT NOT NULL,
            short_name TEXT NOT NULL
        );
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS attractions (
            attraction_id TEXT PRIMARY KEY,
            park_id TEXT NOT NULL,
            name TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            first_seen_utc TEXT NOT NULL,
            last_seen_utc TEXT NOT NULL,
            FOREIGN KEY (park_id) REFERENCES parks (park_id)
        );
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS wait_snapshots (
            snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
            attraction_id TEXT NOT NULL,
            recorded_at_utc TEXT NOT NULL,
            status TEXT NOT NULL,
            wait_minutes INTEGER,
            session_type TEXT NOT NULL DEFAULT 'REGULAR',
            FOREIGN KEY (attraction_id) REFERENCES attractions (attraction_id)
        );
    """)

    cursor.execute("PRAGMA table_info(wait_snapshots);")
    existing_columns = {row[1] for row in cursor.fetchall()}
    if "session_type" not in existing_columns:
        cursor.execute("ALTER TABLE wait_snapshots ADD COLUMN session_type TEXT NOT NULL DEFAULT 'REGULAR';")

    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_attraction_time
        ON wait_snapshots (attraction_id, recorded_at_utc DESC);
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_recorded_at
        ON wait_snapshots (recorded_at_utc DESC);
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_session_type
        ON wait_snapshots (session_type, recorded_at_utc DESC);
    """)

    conn.commit()


def store_park_snapshot(
    conn: sqlite3.Connection,
    park_meta: Dict[str, str],
    api_payload: Dict[str, Any],
    batch_timestamp_utc: str,
    session_type: str,
) -> int:
    """
    Upserts park/attraction metadata and inserts new wait-time snapshot rows
    tagged with session_type ('REGULAR' or 'AFTER_HOURS').
    """
    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO parks (park_id, park_name, short_name)
        VALUES (?, ?, ?)
        ON CONFLICT(park_id) DO UPDATE SET
            park_name = excluded.park_name,
            short_name = excluded.short_name;
        """,
        (park_meta["park_id"], park_meta["park_name"], park_meta["short_name"]),
    )

    live_entities = api_payload.get("liveData", [])
    inserted_count = 0

    for item in live_entities:
        if item.get("entityType", "") != "ATTRACTION":
            continue

        attraction_id = item.get("id")
        name = item.get("name", "Unknown Attraction").strip()
        status = item.get("status", "CLOSED").upper()

        if not attraction_id:
            continue

        wait_minutes: Optional[int] = None
        queue_data = item.get("queue", {})
        if isinstance(queue_data, dict):
            standby = queue_data.get("STANDBY", {})
            if isinstance(standby, dict) and standby.get("waitTime") is not None:
                try:
                    wait_minutes = int(standby["waitTime"])
                except (ValueError, TypeError):
                    wait_minutes = None

        if status not in {"OPERATING", "DOWN", "CLOSED", "REFURBISHMENT"}:
            status = "CLOSED"

        cursor.execute(
            """
            INSERT INTO attractions (attraction_id, park_id, name, entity_type, first_seen_utc, last_seen_utc)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(attraction_id) DO UPDATE SET
                name = excluded.name,
                last_seen_utc = excluded.last_seen_utc;
            """,
            (attraction_id, park_meta["park_id"], name, "ATTRACTION", batch_timestamp_utc, batch_timestamp_utc),
        )

        cursor.execute(
            """
            INSERT INTO wait_snapshots (attraction_id, recorded_at_utc, status, wait_minutes, session_type)
            VALUES (?, ?, ?, ?, ?);
            """,
            (attraction_id, batch_timestamp_utc, status, wait_minutes, session_type),
        )
        inserted_count += 1

    conn.commit()
    return inserted_count


# ---------------------------------------------------------------------------
# Step 3: Analyze & Export (Analytical SQL Queries -> Static JSON)
# ---------------------------------------------------------------------------
# Dashboard analytics filter to session_type = 'REGULAR' so after-hours
# events (including December holiday parties) remain stored in SQLite for
# later study without skewing regular park metrics.

SQL_LATEST_WITH_ROLLING_AVG = """
WITH RegularSnapshots AS (
    SELECT attraction_id, recorded_at_utc, status, wait_minutes
    FROM wait_snapshots
    WHERE session_type = 'REGULAR'
),
LatestTimestamp AS (
    SELECT attraction_id, MAX(recorded_at_utc) AS max_time
    FROM RegularSnapshots
    GROUP BY attraction_id
),
RollingStats AS (
    SELECT
        attraction_id,
        ROUND(AVG(CASE WHEN status = 'OPERATING' AND wait_minutes IS NOT NULL THEN wait_minutes END), 1) AS rolling_avg_wait,
        MAX(CASE WHEN status = 'OPERATING' THEN wait_minutes END) AS max_recorded_wait,
        COUNT(*) AS total_samples
    FROM (
        SELECT
            attraction_id,
            status,
            wait_minutes,
            ROW_NUMBER() OVER (PARTITION BY attraction_id ORDER BY recorded_at_utc DESC) AS rn
        FROM RegularSnapshots
    )
    WHERE rn <= 28
    GROUP BY attraction_id
)
SELECT
    a.attraction_id,
    a.name AS attraction_name,
    p.park_id,
    p.park_name,
    p.short_name,
    ws.status,
    COALESCE(ws.wait_minutes, 0) AS current_wait,
    COALESCE(rs.rolling_avg_wait, 0) AS rolling_avg_wait,
    COALESCE(rs.max_recorded_wait, 0) AS max_recorded_wait,
    ROUND(COALESCE(ws.wait_minutes, 0) - COALESCE(rs.rolling_avg_wait, 0), 1) AS anomaly_delta,
    ws.recorded_at_utc
FROM attractions a
JOIN parks p ON a.park_id = p.park_id
JOIN LatestTimestamp lt ON a.attraction_id = lt.attraction_id
JOIN RegularSnapshots ws ON ws.attraction_id = lt.attraction_id AND ws.recorded_at_utc = lt.max_time
LEFT JOIN RollingStats rs ON a.attraction_id = rs.attraction_id
ORDER BY p.park_name ASC, current_wait DESC, a.name ASC;
""".strip()

SQL_PARK_SUMMARY = """
WITH RegularSnapshots AS (
    SELECT attraction_id, recorded_at_utc, status, wait_minutes
    FROM wait_snapshots
    WHERE session_type = 'REGULAR'
),
LatestTimestamp AS (
    SELECT attraction_id, MAX(recorded_at_utc) AS max_time
    FROM RegularSnapshots
    GROUP BY attraction_id
)
SELECT
    p.park_id,
    p.park_name,
    p.short_name,
    COUNT(a.attraction_id) AS total_attractions,
    SUM(CASE WHEN ws.status = 'OPERATING' THEN 1 ELSE 0 END) AS operating_count,
    SUM(CASE WHEN ws.status = 'DOWN' THEN 1 ELSE 0 END) AS down_count,
    SUM(CASE WHEN ws.status IN ('CLOSED', 'REFURBISHMENT') THEN 1 ELSE 0 END) AS closed_count,
    ROUND(AVG(CASE WHEN ws.status = 'OPERATING' AND ws.wait_minutes IS NOT NULL THEN ws.wait_minutes END), 1) AS avg_wait_minutes,
    MAX(CASE WHEN ws.status = 'OPERATING' THEN ws.wait_minutes ELSE 0 END) AS max_wait_minutes
FROM parks p
JOIN attractions a ON p.park_id = a.park_id
JOIN LatestTimestamp lt ON a.attraction_id = lt.attraction_id
JOIN RegularSnapshots ws ON ws.attraction_id = lt.attraction_id AND ws.recorded_at_utc = lt.max_time
GROUP BY p.park_id, p.park_name, p.short_name
ORDER BY avg_wait_minutes DESC;
""".strip()

SQL_HISTORICAL_TRENDS = """
SELECT
    p.park_id,
    p.park_name,
    ws.recorded_at_utc,
    ROUND(AVG(CASE WHEN ws.status = 'OPERATING' AND ws.wait_minutes IS NOT NULL THEN ws.wait_minutes END), 1) AS avg_wait,
    MAX(CASE WHEN ws.status = 'OPERATING' THEN ws.wait_minutes ELSE 0 END) AS peak_wait
FROM wait_snapshots ws
JOIN attractions a ON ws.attraction_id = a.attraction_id
JOIN parks p ON a.park_id = p.park_id
WHERE ws.session_type = 'REGULAR'
  AND ws.recorded_at_utc IN (
      SELECT DISTINCT recorded_at_utc
      FROM wait_snapshots
      WHERE session_type = 'REGULAR'
      ORDER BY recorded_at_utc DESC
      LIMIT 28
  )
GROUP BY p.park_id, p.park_name, ws.recorded_at_utc
ORDER BY ws.recorded_at_utc ASC;
""".strip()

SQL_ANOMALY_ALERTS = """
WITH RegularSnapshots AS (
    SELECT attraction_id, recorded_at_utc, status, wait_minutes
    FROM wait_snapshots
    WHERE session_type = 'REGULAR'
),
LatestTimestamp AS (
    SELECT attraction_id, MAX(recorded_at_utc) AS max_time
    FROM RegularSnapshots
    GROUP BY attraction_id
),
RollingStats AS (
    SELECT
        attraction_id,
        AVG(CASE WHEN status = 'OPERATING' AND wait_minutes IS NOT NULL THEN wait_minutes END) AS avg_wait
    FROM (
        SELECT
            attraction_id,
            status,
            wait_minutes,
            ROW_NUMBER() OVER (PARTITION BY attraction_id ORDER BY recorded_at_utc DESC) AS rn
        FROM RegularSnapshots
    )
    WHERE rn <= 28
    GROUP BY attraction_id
)
SELECT
    a.name AS attraction_name,
    p.park_name,
    ws.status,
    COALESCE(ws.wait_minutes, 0) AS current_wait,
    ROUND(COALESCE(rs.avg_wait, 0), 1) AS rolling_avg_wait,
    ROUND(COALESCE(ws.wait_minutes, 0) - COALESCE(rs.avg_wait, 0), 1) AS spike_delta
FROM attractions a
JOIN parks p ON a.park_id = p.park_id
JOIN LatestTimestamp lt ON a.attraction_id = lt.attraction_id
JOIN RegularSnapshots ws ON ws.attraction_id = lt.attraction_id AND ws.recorded_at_utc = lt.max_time
LEFT JOIN RollingStats rs ON a.attraction_id = rs.attraction_id
WHERE ws.status = 'DOWN'
   OR (ws.status = 'OPERATING' AND (ws.wait_minutes - COALESCE(rs.avg_wait, 0)) >= 15)
ORDER BY
    CASE WHEN ws.status = 'DOWN' THEN 0 ELSE 1 END ASC,
    spike_delta DESC
LIMIT 12;
""".strip()


def export_dashboard_json(conn: sqlite3.Connection, batch_timestamp_utc: str) -> None:
    """
    Executes analytical SQL queries and writes a structured JSON file for GitHub Pages.
    """
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(SQL_PARK_SUMMARY)
    park_summaries = [dict(row) for row in cursor.fetchall()]

    cursor.execute(SQL_LATEST_WITH_ROLLING_AVG)
    attractions = [dict(row) for row in cursor.fetchall()]

    cursor.execute(SQL_HISTORICAL_TRENDS)
    trend_rows = [dict(row) for row in cursor.fetchall()]

    trends_by_park: Dict[str, List[Dict[str, Any]]] = {}
    for row in trend_rows:
        pid = row["park_id"]
        if pid not in trends_by_park:
            trends_by_park[pid] = []
        trends_by_park[pid].append({
            "timestamp": row["recorded_at_utc"],
            "avg_wait": row["avg_wait"] if row["avg_wait"] is not None else 0,
            "peak_wait": row["peak_wait"] if row["peak_wait"] is not None else 0,
        })

    cursor.execute(SQL_ANOMALY_ALERTS)
    anomalies = [dict(row) for row in cursor.fetchall()]

    cursor.execute("""
        SELECT
            attraction_id,
            recorded_at_utc,
            status,
            COALESCE(wait_minutes, 0) AS wait_minutes
        FROM (
            SELECT
                attraction_id,
                recorded_at_utc,
                status,
                wait_minutes,
                ROW_NUMBER() OVER (PARTITION BY attraction_id ORDER BY recorded_at_utc DESC) AS rn
            FROM wait_snapshots
            WHERE session_type = 'REGULAR'
        )
        WHERE rn <= 14
        ORDER BY attraction_id, recorded_at_utc ASC;
    """)
    ride_history: Dict[str, List[Dict[str, Any]]] = {}
    for row in cursor.fetchall():
        aid = row["attraction_id"]
        if aid not in ride_history:
            ride_history[aid] = []
        ride_history[aid].append({
            "timestamp": row["recorded_at_utc"],
            "status": row["status"],
            "wait_minutes": row["wait_minutes"],
        })

    cursor.execute("SELECT COUNT(*) AS total_rows FROM wait_snapshots;")
    total_db_snapshots = cursor.fetchone()["total_rows"]

    cursor.execute("SELECT COUNT(*) AS after_hours_rows FROM wait_snapshots WHERE session_type = 'AFTER_HOURS';")
    after_hours_snapshots = cursor.fetchone()["after_hours_rows"]

    payload = {
        "metadata": {
            "last_updated_utc": batch_timestamp_utc,
            "total_db_snapshots": total_db_snapshots,
            "after_hours_snapshots": after_hours_snapshots,
            "parks_tracked": len(WDW_PARKS),
        },
        "park_summaries": park_summaries,
        "anomalies": anomalies,
        "attractions": attractions,
        "trends_by_park": trends_by_park,
        "ride_history": ride_history,
        "sql_queries": {
            "park_summary": SQL_PARK_SUMMARY,
            "rolling_averages_and_deltas": SQL_LATEST_WITH_ROLLING_AVG,
            "anomaly_detection": SQL_ANOMALY_ALERTS,
            "historical_trends": SQL_HISTORICAL_TRENDS,
        },
    }

    JSON_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(JSON_OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)

    logger.info("Exported dashboard JSON to %s (%d attractions).", JSON_OUTPUT_PATH, len(attractions))


# ---------------------------------------------------------------------------
# Main Orchestrator
# ---------------------------------------------------------------------------

def main() -> None:
    now_utc = datetime.now(timezone.utc)
    now_eastern = now_utc.astimezone(EASTERN_TZ)
    batch_timestamp_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    logger.info(
        "Starting WDW Wait-Time Pipeline run at %s (%s ET)",
        batch_timestamp_utc,
        now_eastern.strftime("%Y-%m-%d %H:%M"),
    )

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)

    try:
        init_database(conn)

        active_parks = 0
        skipped_closed_parks = 0
        total_records = 0

        for park in WDW_PARKS:
            live_data = fetch_json_with_retries(
                LIVE_API_URL.format(entity_id=park["park_id"]),
                f"{park['park_name']} (/live)",
            )
            if live_data is None:
                logger.warning("Skipping %s due to /live API unavailability.", park["park_name"])
                continue

            schedule_data = fetch_json_with_retries(
                SCHEDULE_API_URL.format(entity_id=park["park_id"]),
                f"{park['park_name']} (/schedule)",
            )

            session_type = classify_park_session(schedule_data, live_data, now_utc)
            if session_type is None:
                skipped_closed_parks += 1
                logger.info("%s is currently closed with no operating rides; skipping DB insert.", park["park_name"])
                continue

            count = store_park_snapshot(conn, park, live_data, batch_timestamp_utc, session_type)
            total_records += count
            active_parks += 1
            logger.info(
                "Stored %d %s attraction snapshots for %s.",
                count,
                session_type,
                park["park_name"],
            )

        export_dashboard_json(conn, batch_timestamp_utc)
        logger.info(
            "Pipeline completed: %d active parks recorded, %d closed parks skipped, %d new snapshots.",
            active_parks,
            skipped_closed_parks,
            total_records,
        )

    finally:
        conn.close()


if __name__ == "__main__":
    main()
