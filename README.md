# Daily ETL Pipeline with Airflow

A daily pipeline that extracts weather forecasts from a public API, validates them, and loads them into PostgreSQL for analytics and forecast comparison.

## Problem / Motivation

Weather forecasts are revised every time an API is queried: the same hour can have different temperature or precipitation values depending on when it was fetched. Storing only the latest version silently discards this history, which makes it impossible to compare forecasts over time.

This project keeps every fetch append-only in a raw table and exposes a separate materialized view that shows only the latest version of each hour. That way, two consumers are served from the same data: the analytics team reads current forecasts, while the modeling team can compare older revisions against newer ones for calibration.

> Airflow integration is in progress — the current version runs the extract and load steps manually.

## Architecture / Data Flow

```
Open-Meteo API
      ↓
extract.py  (Python, requests)
      ↓
weather_raw.json              ← raw response, kept for replay
      ↓
load.py  (psycopg3, COPY)
      ↓
PostgreSQL: weather2          ← append-only, every fetch is a new row
      ↓
weather2_latest               ← materialized view, latest row per (lat, lon, time)
      ↓
(planned) Airflow DAG: extract → load → refresh
```

## Tech Stack

- **Language:** Python 3.12
- **Database:** PostgreSQL
- **DB driver:** psycopg3 (with `COPY` for bulk inserts)
- **Config:** `python-dotenv` (`.env`)
- **Planned:** Apache Airflow 2.9 for scheduling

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
- **JSON kept on disk.** If `load.py` fails, the JSON can be replayed without hitting the API again (and without losing that day's data).

## How to Run

```bash
# 1. Setup
python3 -m venv .venv
source .venv/bin/activate
pip install "psycopg[binary]" python-dotenv requests

# 2. Configure
cp .env.example .env    # fill in DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME

# 3. Extract
python extract.py       # writes weather_raw.json

# 4. Load
python load.py          # COPY into weather2, then refresh weather2_latest
```

Verify:

```sql
SELECT count(*) FROM weather2;          -- grows on every run
SELECT count(*) FROM weather2_latest;   -- stays constant for the same time range
```

## What's Done / What's Next

**Done:**
- Extract from API → JSON
- Validate + transform (columnar JSON → rows)
- Load with `COPY` into `weather2` (append-only)
- `weather2_latest` materialized view + unique index + refresh

**Next:**
- Wrap `extract → load → refresh` in an Airflow DAG
- Add backfill for missed days (`catchup=True`)
- Write tests for the transform step

## Limitations

- Runs on a local machine; nothing executes while it is powered off. This is a deliberate trade-off to avoid server cost at this stage.
- The API has no SLA; a failed fetch just means that day's data has to be backfilled later.
- `Airflow` is planned but not yet integrated.