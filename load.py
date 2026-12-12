import json
from pathlib import Path
data = json.loads(Path("weather_raw.json").read_text())
n = len(data["hourly"]["time"])
print("n =", n)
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

import os
import psycopg
from dotenv import load_dotenv

load_dotenv()

COLUMNS = (
    "latitude", "longitude", "time",
    "temperature_2m", "relative_humidity_2m", "rain",
    "precipitation", "wind_speed_10m", "temperature_80m",
)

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