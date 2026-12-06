"""
Walt Disney World Attraction Wait-Time ETL Pipeline & Analytics Exporter.

This script performs three main steps:
1. EXTRACT: Fetches live attraction data for all 4 Walt Disney World theme parks
   from the free ThemeParks.wiki v1 REST API with retry logic and error handling.
2. LOAD: Normalizes and stores parks, attractions, and timestamped wait-time
   snapshots in a local SQLite3 relational database (data/wdw_waits.db).
3. ANALYZE & EXPORT: Runs analytical SQL queries (rolling averages, top longest
   waits, and anomaly detection) and saves a compact JSON file for the static
   GitHub Pages web dashboard (docs/data/wdw_dashboard.json).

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

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

# Configure clean, timestamped console logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# Resolve project paths relative to this script's location
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "data" / "wdw_waits.db"
JSON_OUTPUT_PATH = PROJECT_ROOT / "docs" / "data" / "wdw_dashboard.json"

# Official ThemeParks.wiki Entity UUIDs for the 4 Walt Disney World theme parks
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

API_BASE_URL = "https://api.themeparks.wiki/v1/entity/{entity_id}/live"
REQUEST_TIMEOUT_SECONDS = 15
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 2


# ---------------------------------------------------------------------------
# Step 1: Extract (HTTP Client with Retries & Graceful Fallback)
# ---------------------------------------------------------------------------

def fetch_park_live_data(park_id: str, park_name: str) -> Optional[Dict[str, Any]]:
    """
    Fetches live entity data from ThemeParks.wiki with exponential backoff retries.
    Returns parsed JSON dictionary on success, or None if all retries fail.
    """
    url = API_BASE_URL.format(entity_id=park_id)
    headers = {
        "User-Agent": "WDW-WaitTimes-Portfolio-Pipeline/1.0 (Educational Project)",
        "Accept": "application/json",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.info("Fetching %s (Attempt %d/%d)...", park_name, attempt, MAX_RETRIES)
            req = urllib.request.Request(url, headers=headers, method="GET")

            with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                status_code = response.getcode()
                if status_code != 200:
                    raise urllib.error.HTTPError(
                        url, status_code, f"Unexpected HTTP status {status_code}", response.headers, None
                    )

                raw_body = response.read().decode("utf-8")
                data = json.loads(raw_body)
                logger.info("Successfully fetched %s.", park_name)
                return data

        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError) as exc:
            logger.warning("Attempt %d failed for %s: %s", attempt, park_name, exc)
            if attempt < MAX_RETRIES:
                sleep_duration = RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                logger.info("Waiting %d seconds before retrying...", sleep_duration)
                time.sleep(sleep_duration)
            else:
                logger.error("All %d attempts failed for %s. Skipping park.", MAX_RETRIES, park_name)

    return None


# ---------------------------------------------------------------------------
# Step 2: Load (SQLite Schema Management & Normalization)
# ---------------------------------------------------------------------------

def init_database(conn: sqlite3.Connection) -> None:
    """
    Creates normalized relational tables and indexes if they do not exist.
    """
    cursor = conn.cursor()

    # Enable foreign key enforcement in SQLite
    cursor.execute("PRAGMA foreign_keys = ON;")

    # Table 1: Parks master table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS parks (
            park_id TEXT PRIMARY KEY,
            park_name TEXT NOT NULL,
            short_name TEXT NOT NULL
        );
    """)

    # Table 2: Attractions dimension table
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

    # Table 3: Timestamped wait-time fact table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS wait_snapshots (
            snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
            attraction_id TEXT NOT NULL,
            recorded_at_utc TEXT NOT NULL,
            status TEXT NOT NULL,
            wait_minutes INTEGER,
            FOREIGN KEY (attraction_id) REFERENCES attractions (attraction_id)
        );
    """)

    # Indexes to keep analytical queries fast as data grows
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_attraction_time
        ON wait_snapshots (attraction_id, recorded_at_utc DESC);
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_recorded_at
        ON wait_snapshots (recorded_at_utc DESC);
    """)

    conn.commit()


def store_park_snapshot(
    conn: sqlite3.Connection,
    park_meta: Dict[str, str],
    api_payload: Dict[str, Any],
    batch_timestamp_utc: str,
) -> int:
    """
    Upserts park/attraction metadata and inserts new wait-time snapshot rows.
    Returns the number of attraction records processed.
    """
    cursor = conn.cursor()

    # 1. Upsert park record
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
        # Filter strictly for rides/attractions (exclude restaurants, shows without queues, etc.)
        entity_type = item.get("entityType", "")
        if entity_type != "ATTRACTION":
            continue

        attraction_id = item.get("id")
        name = item.get("name", "Unknown Attraction").strip()
        status = item.get("status", "CLOSED").upper()

        if not attraction_id:
            continue

        # Extract standby wait time in minutes if available
        wait_minutes: Optional[int] = None
        queue_data = item.get("queue", {})
        if isinstance(queue_data, dict):
            standby = queue_data.get("STANDBY", {})
            if isinstance(standby, dict) and standby.get("waitTime") is not None:
                try:
                    wait_minutes = int(standby["waitTime"])
                except (ValueError, TypeError):
                    wait_minutes = None

        # Normalize status values to standard categories
        if status not in {"OPERATING", "DOWN", "CLOSED", "REFURBISHMENT"}:
            status = "CLOSED"

        # 2. Upsert attraction metadata
        cursor.execute(
            """
            INSERT INTO attractions (attraction_id, park_id, name, entity_type, first_seen_utc, last_seen_utc)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(attraction_id) DO UPDATE SET
                name = excluded.name,
                last_seen_utc = excluded.last_seen_utc;
            """,
            (attraction_id, park_meta["park_id"], name, entity_type, batch_timestamp_utc, batch_timestamp_utc),
        )

        # 3. Insert point-in-time snapshot
        cursor.execute(
            """
            INSERT INTO wait_snapshots (attraction_id, recorded_at_utc, status, wait_minutes)
            VALUES (?, ?, ?, ?);
            """,
            (attraction_id, batch_timestamp_utc, status, wait_minutes),
        )
        inserted_count += 1

    conn.commit()
    return inserted_count


# ---------------------------------------------------------------------------
# Step 3: Analyze & Export (Analytical SQL Queries -> Static JSON)
# ---------------------------------------------------------------------------

# Store the exact SQL queries as constants so we can both execute them AND
# display them inside the frontend's "Inspect SQL" drawer.

SQL_LATEST_WITH_ROLLING_AVG = """
WITH LatestTimestamp AS (
    SELECT attraction_id, MAX(recorded_at_utc) AS max_time
    FROM wait_snapshots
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
        FROM wait_snapshots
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
JOIN wait_snapshots ws ON ws.attraction_id = lt.attraction_id AND ws.recorded_at_utc = lt.max_time
LEFT JOIN RollingStats rs ON a.attraction_id = rs.attraction_id
ORDER BY p.park_name ASC, current_wait DESC, a.name ASC;
""".strip()

SQL_PARK_SUMMARY = """
WITH LatestTimestamp AS (
    SELECT attraction_id, MAX(recorded_at_utc) AS max_time
    FROM wait_snapshots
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
JOIN wait_snapshots ws ON ws.attraction_id = lt.attraction_id AND ws.recorded_at_utc = lt.max_time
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
WHERE ws.recorded_at_utc IN (
    SELECT DISTINCT recorded_at_utc
    FROM wait_snapshots
    ORDER BY recorded_at_utc DESC
    LIMIT 28
)
GROUP BY p.park_id, p.park_name, ws.recorded_at_utc
ORDER BY ws.recorded_at_utc ASC;
""".strip()

SQL_ANOMALY_ALERTS = """
WITH LatestTimestamp AS (
    SELECT attraction_id, MAX(recorded_at_utc) AS max_time
    FROM wait_snapshots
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
        FROM wait_snapshots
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
JOIN wait_snapshots ws ON ws.attraction_id = lt.attraction_id AND ws.recorded_at_utc = lt.max_time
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

    # 1. Park-level summary KPIs
    cursor.execute(SQL_PARK_SUMMARY)
    park_summaries = [dict(row) for row in cursor.fetchall()]

    # 2. All attractions with rolling averages and anomaly deltas
    cursor.execute(SQL_LATEST_WITH_ROLLING_AVG)
    attractions = [dict(row) for row in cursor.fetchall()]

    # 3. Historical park trend series (last 28 snapshots ~ 7 days at 6-hour intervals)
    cursor.execute(SQL_HISTORICAL_TRENDS)
    trend_rows = [dict(row) for row in cursor.fetchall()]

    # Organize trends by park_id for easy Chart.js rendering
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

    # 4. Anomaly & downtime alerts
    cursor.execute(SQL_ANOMALY_ALERTS)
    anomalies = [dict(row) for row in cursor.fetchall()]

    # 5. Individual ride history (last 14 snapshots per ride for modal/chart inspection)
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

    # Total database snapshot count
    cursor.execute("SELECT COUNT(*) AS total_rows FROM wait_snapshots;")
    total_db_snapshots = cursor.fetchone()["total_rows"]

    payload = {
        "metadata": {
            "last_updated_utc": batch_timestamp_utc,
            "total_db_snapshots": total_db_snapshots,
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
    batch_timestamp_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    logger.info("Starting WDW Wait-Time Pipeline run at %s", batch_timestamp_utc)

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)

    try:
        init_database(conn)

        successful_parks = 0
        total_records = 0

        for park in WDW_PARKS:
            live_data = fetch_park_live_data(park["park_id"], park["park_name"])
            if live_data is not None:
                count = store_park_snapshot(conn, park, live_data, batch_timestamp_utc)
                total_records += count
                successful_parks += 1
                logger.info("Stored %d attraction snapshots for %s.", count, park["park_name"])
            else:
                logger.warning("Skipping database insert for %s due to API unavailability.", park["park_name"])

        if successful_parks == 0:
            logger.warning("No parks could be fetched during this run. Re-exporting existing DB data.")

        # Always export JSON so the dashboard reflects the latest available database state
        export_dashboard_json(conn, batch_timestamp_utc)
        logger.info(
            "Pipeline completed: %d/%d parks updated, %d new snapshots recorded.",
            successful_parks,
            len(WDW_PARKS),
            total_records,
        )

    finally:
        conn.close()


if __name__ == "__main__":
    main()
