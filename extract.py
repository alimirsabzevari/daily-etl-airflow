import requests
import json
import csv
import psycopg
import os
from dotenv import load_dotenv
url = "https://api.open-meteo.com/v1/forecast?latitude=52.52&longitude=13.41&hourly=temperature_2m,relative_humidity_2m,rain,precipitation,wind_speed_10m,temperature_80m&past_days=92&forecast_days=16"
r = requests.get(url)
data = r.json()
temperature_2m = data["hourly"]["temperature_2m"]
relative_humidity_2m = data["hourly"]["relative_humidity_2m"]
rain = data["hourly"]["rain"]
precipitation = data["hourly"]["precipitation"]
wind_speed_10m = data["hourly"]["wind_speed_10m"]
temperature_80m = data["hourly"]["temperature_80m"]
time = data["hourly"]["time"]
latitude = data["latitude"]
longitude = data["longitude"]
header = ["latitude", "longitude"] + list(data["hourly"].keys())
print(header)
weather_rows = list(zip(time, temperature_2m, relative_humidity_2m, rain, precipitation, wind_speed_10m, temperature_80m))
lat = [latitude] * len(data["hourly"]["time"])
lon = [longitude] * len(data["hourly"]["time"])
rows = [
    (latitude, longitude, *weather_row)
    for latitude, longitude, weather_row in zip(lat, lon, weather_rows)
]
print(rows[0])
# with open("weather2.0.csv", "w", newline="", encoding="utf=8") as f:
#     writer = csv.writer(f)
#     writer.writerow(header)
#     writer.writerows(rows)
with open("weather_raw.json", "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, indent=2)

# load_dotenv()

# conn = psycopg.connect(
#     host=os.environ["DB_HOST"],
#     port=os.environ["DB_PORT"],
#     user=os.environ["DB_USER"],
#     password=os.environ["DB_PASSWORD"],
#     dbname=os.environ["DB_NAME"],
# )
# print("connected!")
# with conn.cursor() as cur:
#     cur.execute("select count(*) from weather2")
#     print("rows:", cur.fetchone()[0])

# conn.close()

# with cursor.copy("copy weather2 (latitude,longitude,time,temperature_2m,relative_humidity_2m,rain,precipitation,wind_speed_10m,temperature_80m) from stdin") as copy:
#     for row in rows:
#         copy.write_row(row)




















