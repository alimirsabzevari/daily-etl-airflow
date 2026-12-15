from datetime import timedelta
from datetime import date
import requests
import json
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent

def get_weather(lat, lon, target_date):
    url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&hourly=temperature_2m,rain,precipitation,wind_speed_10m,temperature_80m,relative_humidity_2m&start_date={target_date}&end_date={target_date}"
    r = requests.get(url)
    data = r.json()
    return data
    
def run_extract(target_date = None):
    if target_date is None:
        target_date = date.today() - timedelta(days=1)
    data = get_weather(36.2688, 50.0041, target_date)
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
    weather_rows = list(zip(time, temperature_2m, relative_humidity_2m, rain, precipitation, wind_speed_10m, temperature_80m))
    lat = [latitude] * len(data["hourly"]["time"])
    lon = [longitude] * len(data["hourly"]["time"])
    rows = [
        (latitude, longitude, *weather_row)
        for latitude, longitude, weather_row in zip(lat, lon, weather_rows)
    ]
    target_date_str = str(target_date)  
    out_path = PROJECT_DIR / f"weather_raw_{target_date_str}.json"
    
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    print(f"extracted to {out_path}")

if __name__ == "__main__":
    run_extract()




















