from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2
import requests

default_args = {"owner": "airflow", "retries": 2, "retry_delay": timedelta(minutes=5)}

MAJOR_HUBS = ['ATL', 'ORD', 'DFW', 'DEN', 'LAX', 'JFK', 'SFO', 'LAS', 'SEA', 'PHX', 'MIA', 'CLT', 'EWR', 'MCO', 'BOS']
AIRPORT_COORDS = {
    "ATL": (33.6407, -84.4277), "DFW": (32.8998, -97.0403), "DEN": (39.8561, -104.6737),
    "ORD": (41.9742, -87.9073), "CLT": (35.2140, -80.9431), "LAX": (33.9416, -118.4085),
    "PHX": (33.4373, -112.0078), "LAS": (36.0840, -115.1537), "SEA": (47.4502, -122.3088),
    "MCO": (28.4312, -81.3081), "BOS": (42.3656, -71.0096), "SFO": (37.6213, -122.3790),
    "EWR": (40.6895, -74.1745), "JFK": (40.6413, -73.7781), "MIA": (25.7959, -80.2870),
}

def warmup_weather(**context):
    import os
    conn = psycopg2.connect(os.getenv("APP_DATABASE_URL", "postgresql://mlops:mlops@postgres:5432/mlops"))
    cur = conn.cursor()
    for airport in MAJOR_HUBS:
        if airport not in AIRPORT_COORDS:
            continue
        lat, lon = AIRPORT_COORDS[airport]
        try:
            resp = requests.get("https://api.open-meteo.com/v1/forecast", params={
                "latitude": lat, "longitude": lon,
                "hourly": ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "snowfall", "weather_code", "wind_speed_10m", "wind_gusts_10m"],
                "timezone": "America/New_York"
            }, timeout=30)
            data = resp.json()
            hourly = data.get("hourly", {})
            times = hourly.get("time", [])
            for i, t in enumerate(times[:72]):
                ts = datetime.strptime(t, "%Y-%m-%dT%H:%M")
                cur.execute("""
                    INSERT INTO weather_hourly (airport, ts_hour, temperature_2m, relative_humidity_2m, precipitation, rain, snowfall, weather_code, wind_speed_10m, wind_gusts_10m, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (airport, ts_hour) DO UPDATE SET
                        temperature_2m = EXCLUDED.temperature_2m,
                        relative_humidity_2m = EXCLUDED.relative_humidity_2m,
                        precipitation = EXCLUDED.precipitation,
                        rain = EXCLUDED.rain,
                        snowfall = EXCLUDED.snowfall,
                        weather_code = EXCLUDED.weather_code,
                        wind_speed_10m = EXCLUDED.wind_speed_10m,
                        wind_gusts_10m = EXCLUDED.wind_gusts_10m,
                        updated_at = NOW()
                """, (airport, ts, hourly["temperature_2m"][i], hourly["relative_humidity_2m"][i], hourly["precipitation"][i], hourly["rain"][i], hourly["snowfall"][i], hourly["weather_code"][i], hourly["wind_speed_10m"][i], hourly["wind_gusts_10m"][i]))
            conn.commit()
        except Exception as e:
            print(f"Error fetching weather for {airport}: {e}")
    cur.close()
    conn.close()

with DAG("weather_warmup", default_args=default_args, schedule_interval="0 */6 * * *", start_date=datetime(2024, 1, 1), catchup=False) as dag:
    PythonOperator(task_id="warmup_weather", python_callable=warmup_weather)

