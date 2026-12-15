# Daily ETL Pipeline with Airflow

A daily pipeline that extracts weather forecasts from a public API, validates them, and loads them into PostgreSQL for analytics and forecast comparison. Orchestrated by Apache Airflow.

## Problem / Motivation

Weather forecasts are revised every time an API is queried: the same hour can have different temperature or precipitation values depending on when it was fetched. Storing only the latest version silently discards this history, which makes it impossible to compare forecasts over time.

This project keeps every fetch append-only in a raw table and exposes a separate materialized view that shows only the latest version of each hour. That way, two consumers are served from the same data: the analytics team reads current forecasts, while the modeling team can compare older revisions against newer ones for calibration.

The pipeline is orchestrated by an Airflow DAG that runs `extract → load → refresh` daily.

## Architecture / Data Flow

```
Open-Meteo API
      ↓
extract.py  (Python, requests)
      ↓
weather_raw_{ds}.json         ← raw response per day, kept for replay
      ↓
load.py  (psycopg3, COPY)
      ↓
PostgreSQL: weather2          ← append-only, every fetch is a new row
      ↓
weather2_latest               ← materialized view, latest row per (lat, lon, time)
      ↓
Airflow DAG (daily at 06:00 UTC): extract → load → refresh
```

## Tech Stack

- **Language:** Python 3.12
- **Database:** PostgreSQL
- **DB driver:** psycopg3 (with `COPY` for bulk inserts)
- **Orchestration:** Apache Airflow 2.9 (standalone)
- **Config:** `python-dotenv` (`.env`)

## Database Schema

**`weather2`** — raw observations, append-only:

| Column | Type | Notes |
|---|---|---|
| `id` | BIGSERIAL | primary key |
| `latitude`, `longitude` | double precision | location |
| `time` | timestamp | observation hour (from API) |
| `temperature_2m` | real | 2m temperature |
| `relative_humidity_2m` | real | |
| `rain` | real | |
| `precipitation` | real | |
| `wind_speed_10m` | real | |
| `temperature_80m` | real | |
| `loaded_at` | timestamptz | when the row was inserted (default `now()`) |

No unique constraint on `(lat, lon, time)` on purpose — every fetch is kept.

**`weather2_latest`** — materialized view:

```sql
SELECT DISTINCT ON (latitude, longitude, time)
       latitude, longitude, time,
       temperature_2m, relative_humidity_2m, rain,
       precipitation, wind_speed_10m, temperature_80m,
       loaded_at
FROM weather2
ORDER BY latitude, longitude, time, loaded_at DESC;
```

Shows only the newest row per `(lat, lon, time)`. Has a unique index on `(lat, lon, time)` so `REFRESH ... CONCURRENTLY` works.

## Design Decisions

- **Append-only raw table.** Forecasts are revised by the provider. Overwriting would lose the previous values, which are exactly what the modeling team needs for calibration.
- **Materialized view instead of a second table.** One source of truth (`weather2`); the "latest" table is derived, not duplicated. Cost: a `REFRESH` is required after each load.
- **`REFRESH ... CONCURRENTLY`.** Without it, the view is locked during refresh, blocking readers.
- **`COPY` instead of `INSERT`.** ~2,500 rows per run; COPY streams them and is much faster than one INSERT per row.
- **Separate `loaded_at` column.** `time` is when the weather was observed; `loaded_at` is when we fetched it. Needed to distinguish newer revisions from older ones.
- **Per-date JSON files.** `weather_raw_{ds}.json` keeps every day's raw response. If `load.py` fails, the JSON can be replayed without hitting the API again.
- **`execution_date` passed via `{{ ds }}`.** Tasks receive the logical date from Airflow, not "today". This makes backfill and idempotency work correctly.

## How to Run

```bash
# 1. Setup
python3 -m venv .venv
source .venv/bin/activate
pip install "psycopg[binary]" python-dotenv requests

# 2. Configure
cp .env.example .env    # fill in DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME

# 3. Run manually (optional)
python extract.py       # writes weather_raw_{yesterday}.json
python load.py          # COPY into weather2, then refresh weather2_latest
```

Verify:

```sql
SELECT count(*) FROM weather2;          -- grows on every run
SELECT count(*) FROM weather2_latest;   -- stays constant for the same time range
```

## Airflow Setup

Airflow runs in standalone mode on the local machine (SQLite metadata DB + SequentialExecutor).

```bash
# Activate Airflow venv and start
source ~/airflow_venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow standalone
```

UI: `http://localhost:8080`

DAG file: `dags/weather_dag.py` (symlinked into `~/airflow/dags/`).

The DAG has three tasks:

```
extract → load → refresh
```

- `extract` calls the Open-Meteo API for the day specified by `{{ ds }}`
- `load` reads `weather_raw_{ds}.json` and copies rows into `weather2`
- `refresh` refreshes `weather2_latest` (materialized view)

**Backfill** (for the last 7 days the Forecast API supports):

```bash
airflow dags backfill -s 2026-12-09 -e 2026-12-13 weather_daily
```

**Note:** the Airflow metadata database (SQLite) is separate from the application database (`test1`). Airflow only connects to `test1` inside the `load` and `refresh` tasks, using the same `.env` file.

## Screenshots

![DAG Graph](docs/screenshots/dag-graph.png)

![DAG Grid](docs/screenshots/dag-grid.png)

## What's Done / What's Next

**Done:**
- Extract from API → per-date JSON (`weather_raw_{ds}.json`)
- Validate + transform (columnar JSON → rows)
- Load with `COPY` into `weather2` (append-only)
- `weather2_latest` materialized view + unique index + refresh
- Airflow DAG: three tasks with dependencies (`extract >> load >> refresh`)
- Schedule: daily at 06:00 UTC
- `catchup=True`, `execution_date` passed via `{{ ds }}`
- Manual backfill verified for the last 7 days

**Next:**
- Unit tests for the transform step (columnar JSON → rows)
- Switch to Open-Meteo Archive API for backfill beyond 7 days
- Better error handling: retry with backoff, alerts on failure

## Limitations

- **Runs locally.** Airflow runs in standalone mode (SQLite metadata DB + SequentialExecutor). Nothing executes while the machine is powered off. For production: PostgreSQL for metadata, a proper executor (Celery/Kubernetes), and a machine that is always on.
- **Backfill window limited by API.** Open-Meteo Forecast API serves roughly the last 7 days. The DAG's `start_date` is set accordingly; backfilling beyond that window would require switching to the Open-Meteo Archive API.
- **The API has no SLA.** A failed fetch just means that day's data has to be backfilled later.