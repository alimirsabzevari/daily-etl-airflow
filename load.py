import json
from pathlib import Path
from datetime import date, timedelta
import os
import psycopg
from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")
    
COLUMNS = (
    "latitude", "longitude", "time",
    "temperature_2m", "relative_humidity_2m", "rain",
    "precipitation", "wind_speed_10m", "temperature_80m",
)

def run_load(target_date=None):
    if target_date is None:
        target_date = date.today() - timedelta(days=1)
    path = PROJECT_DIR / f"weather_raw_{target_date}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    
    n = len(data["hourly"]["time"])
    rows = []
    for i in range(n):
        rows.append({
            "latitude": data["latitude"],
            "longitude": data["longitude"],
            "time": data["hourly"]["time"][i],
            "temperature_2m": data["hourly"]["temperature_2m"][i],
            "relative_humidity_2m": data["hourly"]["relative_humidity_2m"][i],
            "rain": data["hourly"]["rain"][i],
            "precipitation": data["hourly"]["precipitation"][i],
            "wind_speed_10m": data["hourly"]["wind_speed_10m"][i],
            "temperature_80m": data["hourly"]["temperature_80m"][i],
        })
    
    print("rows built:", len(rows))
    print("first row:", rows[0])

    
    with psycopg.connect(
        host=os.environ["DB_HOST"],
        port=os.environ["DB_PORT"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dbname=os.environ["DB_NAME"],
    ) as conn:
        with conn.cursor() as cur:
            stmt = f"COPY weather2 ({', '.join(COLUMNS)}) FROM STDIN"
            with cur.copy(stmt) as copy:
                for r in rows:
                    copy.write_row(tuple(r[c] for c in COLUMNS))
    
    print("inserted", len(rows), "rows")
def run_refresh():
    with psycopg.connect(
        host=os.environ["DB_HOST"],
        port=os.environ["DB_PORT"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dbname=os.environ["DB_NAME"],
        autocommit=True,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY weather2_latest")
    
    print("refreshed weather2_latest")

if __name__ == "__main__":
    run_load()
    run_refresh()