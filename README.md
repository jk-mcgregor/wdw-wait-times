# Walt Disney World Attraction Wait-Time Pipeline & Dashboard

An automated, zero-cost ($0/month) data engineering pipeline and interactive web dashboard that collects, stores, and analyzes live attraction wait times across all four Walt Disney World theme parks (Magic Kingdom, EPCOT, Hollywood Studios, and Animal Kingdom).

> **Disclaimer:** This is an independent educational and portfolio data engineering project. It is not affiliated with, endorsed by, or connected to The Walt Disney Company or any of its subsidiaries.

---

## Problem -> Approach -> Engineering Trade-offs

### The Problem
Theme park wait times fluctuate dynamically throughout the day due to crowd surges, weather, and ride downtime. Tracking historical trends and detecting sudden wait-time anomalies usually requires paying for cloud databases (like AWS RDS), backend servers (like Heroku or Render), and scheduled cron services.

### The Approach
This project implements a **Git-Backed Serverless Architecture**:
1. **Extract & Load:** A zero-dependency Python script (`src/pipeline.py`) queries the free, keyless ThemeParks.wiki REST API every 6 hours via GitHub Actions.
2. **Relational Storage:** Normalized park, attraction, and timestamped snapshot records are stored in a committed SQLite database (`data/wdw_waits.db`).
3. **In-Pipeline Analytics:** The script executes analytical SQL queries (rolling averages, park-wide rankings, and anomaly deltas) and exports a compact static JSON payload (`docs/data/wdw_dashboard.json`).
4. **Static Frontend:** GitHub Pages hosts an interactive HTML/CSS/JS dashboard that reads the pre-computed JSON file directly in the user's browser.

### Engineering Trade-offs
* **SQLite + Static JSON vs. Hosted PostgreSQL + REST API:** A live PostgreSQL server allows real-time arbitrary queries from the browser, but incurs monthly hosting fees and introduces network latency. Pre-computing SQL queries into a static JSON file guarantees **$0 hosting cost**, **zero server maintenance**, and **sub-100ms dashboard load times** via GitHub's global CDN.
* **6-Hour Polling Interval vs. 5-Minute Polling:** Polling every 5 minutes would bloat the Git repository commit history and binary SQLite file size over time. A 6-hour schedule captures morning, afternoon, evening, and overnight states while keeping repository growth sustainable for years.
* **Python Standard Library Only vs. `requests` / `pandas`:** Avoiding third-party `pip` packages eliminates `requirements.txt` dependency conflicts and reduces GitHub Actions runner setup time by skipping package installation steps.

---

## System Architecture

### Mermaid Diagram
```mermaid
flowchart LR
    API[ThemeParks.wiki REST API] -->|HTTPS GET + Retry Logic| PY[src/pipeline.py\nPython Standard Library]
    PY -->|Upsert & Insert| DB[(data/wdw_waits.db\nSQLite3 Database)]
    DB -->|Analytical SQL Queries| PY
    PY -->|Export Compact Payload| JSON[docs/data/wdw_dashboard.json]
    JSON -->|Git Commit & Push| REPO[GitHub Public Repository]
    REPO -->|Deploy /docs| PAGES[GitHub Pages\nInteractive Web Dashboard]
