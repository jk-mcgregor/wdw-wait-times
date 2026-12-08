# Walt Disney World Attraction Wait-Time Pipeline & Dashboard

An automated data pipeline and interactive web dashboard that ingests, stores, and analyzes live attraction wait times across all four Walt Disney World theme parks (Magic Kingdom, EPCOT, Hollywood Studios, and Animal Kingdom).

> **Disclaimer:** This is an independent educational and portfolio data engineering project. It is not affiliated with, endorsed by, or connected to The Walt Disney Company or any of its subsidiaries.

---

## Problem -> Approach -> Engineering Trade-offs

### The Problem
Theme park wait times fluctuate throughout the day due to crowd surges, weather, and ride downtime. Tracking historical trends and surfacing sudden wait-time anomalies typically requires managing a persistent database instance, an application server, and separate job-scheduling infrastructure.

### The Approach
This project uses a **Git-backed static-first architecture** that eliminates persistent server infrastructure:
1. **Extract & Load:** A self-contained Python script (`src/pipeline.py`) polls the ThemeParks.wiki REST API every 6 hours via GitHub Actions.
2. **Relational Storage:** Normalized park, attraction, and timestamped snapshot records are written to a version-controlled SQLite database (`data/wdw_waits.db`).
3. **In-Pipeline Analytics:** During each run, the pipeline executes analytical SQL queries (rolling averages, park-wide rankings, and anomaly deltas) and serializes the results into a compact JSON payload (`docs/data/wdw_dashboard.json`).
4. **Static Frontend:** GitHub Pages serves an HTML/CSS/JS dashboard that reads the pre-computed JSON snapshot directly in the browser.

### Engineering Trade-offs
* **SQLite + Pre-Computed JSON vs. Live Database + API Server:** A hosted PostgreSQL instance supports arbitrary ad-hoc queries from the client, but adds infrastructure overhead, connection management, and network latency. Pre-computing analytical queries into a static JSON artifact keeps operational overhead minimal, eliminates server maintenance, and delivers sub-100ms dashboard loads over GitHub's CDN.
* **6-Hour Polling Interval vs. High-Frequency Polling:** Polling every 5 minutes would rapidly inflate Git commit history and binary SQLite file size. A 6-hour cadence captures morning, afternoon, evening, and overnight operating patterns while keeping repository growth predictable and sustainable.
* **Python Standard Library vs. Third-Party Packages:** Relying exclusively on the Python standard library avoids `requirements.txt` dependency drift and eliminates package installation steps during CI runs.

---

## System Architecture

```mermaid
flowchart LR
    API[ThemeParks.wiki REST API] -->|HTTPS GET + Retry Logic| PY[src/pipeline.py\nPython Standard Library]
    PY -->|Upsert & Insert| DB[(data/wdw_waits.db\nSQLite3 Database)]
    DB -->|Analytical SQL Queries| PY
    PY -->|Export Compact Payload| JSON[docs/data/wdw_dashboard.json]
    JSON -->|Git Commit & Push| REPO[GitHub Repository]
    REPO -->|Deploy /docs| PAGES[GitHub Pages\nInteractive Dashboard]
```

---

## Runbook & Repro Notes

### Repro & Verification
* **Runtime check:** Confirm Python 3.11+ is installed (`python3 --version`). `src/pipeline.py` uses only the Python standard library and requires no third-party packages.
* **Isolated dry run:** Point the pipeline at a temporary SQLite path (such as `/tmp/wdw_repro.db`) during local testing so `data/wdw_waits.db` remains clean.
* **Idempotency check:** Re-run ingestion against the same snapshot timestamp and verify that table row counts do not duplicate.
* **SQL & dashboard check:** Validate rolling-average and anomaly outputs, then serve `docs/` locally (`python3 -m http.server 8080 --directory docs`) and check the browser console for errors.

### Runbook & Troubleshooting
* **Malformed or missing API fields:** Guard payload lookups with `.get()` and safe numeric coercion; log malformed attraction records and skip them so valid entries from the same poll still commit.
* **Timestamps and timezones:** Persist standardized UTC timestamps and format UI labels for `America/New_York`, verifying behavior across park open/close windows and UTC midnight rollovers.
* **GitHub Actions schedule variance:** Scheduled cron workflows can experience queue delays or pause on inactive repositories. Keep `workflow_dispatch` enabled to allow manual runs on demand.
* **Stale dashboard metrics:** Confirm the workflow step updating `docs/data/wdw_dashboard.json` committed cleanly, then perform a hard reload (`Ctrl+Shift+R` or `Cmd+Shift+R`) to bypass cached assets.
* **SQLite storage growth:** Monitor `data/wdw_waits.db` file size as snapshots accumulate and ensure indexes match your lookup and rolling-window filters.
