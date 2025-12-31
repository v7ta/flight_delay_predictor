import os, json, time
from datetime import datetime
import numpy as np
import pandas as pd
import lightgbm as lgb
import joblib
import psycopg2
from kafka import KafkaConsumer, KafkaProducer
import requests

MODEL_PATH = "/app/models/flight_delay_model.txt"
ARTIFACTS_PATH = "/app/models/artifacts.pkl"
DATABASE_URL = os.getenv("DATABASE_URL")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MAJOR_HUBS = ['ATL', 'ORD', 'DFW', 'DEN', 'LAX', 'JFK', 'SFO', 'LAS', 'SEA', 'PHX', 'MIA', 'CLT', 'EWR', 'MCO', 'BOS']

model = lgb.Booster(model_file=MODEL_PATH)
artifacts = joblib.load(ARTIFACTS_PATH)

def get_forecast_weather(lat, lon):
    params = {"latitude": lat, "longitude": lon,
              "hourly": ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "snowfall", "weather_code", "wind_speed_10m", "wind_gusts_10m"],
              "timezone": "America/New_York"}
    return requests.get("https://api.open-meteo.com/v1/forecast", params=params, timeout=10).json()

def build_features(payload):
    origin = payload['origin']
    dest = payload['dest']
    carrier = payload['carrier']
    dep_dt = datetime.fromisoformat(payload['dep_dt'])
    arr_dt = datetime.fromisoformat(payload['arr_dt'])
    distance = payload['distance']
    elapsed_time = payload['elapsed_time']
    
    weather = {}
    for loc, dt, prefix in [(origin, dep_dt, 'origin'), (dest, arr_dt, 'dest')]:
        if loc in artifacts['airports']:
            try:
                forecast = get_forecast_weather(*artifacts['airports'][loc])
                hourly = forecast.get('hourly', {})
                times = hourly.get('time', [])
                target = dt.strftime("%Y-%m-%dT%H:00")
                if target in times:
                    idx = times.index(target)
                    for feat in ['temperature_2m', 'relative_humidity_2m', 'precipitation', 'rain', 'snowfall', 'weather_code', 'wind_speed_10m', 'wind_gusts_10m']:
                        weather[f'{prefix}_{feat}'] = hourly[feat][idx]
            except:
                pass
    
    features = {
        'month': dep_dt.month, 'day_of_month': dep_dt.day, 'day_of_week': dep_dt.weekday() + 1, 'dep_hour': dep_dt.hour,
        'is_morning': int(5 <= dep_dt.hour < 12), 'is_afternoon': int(12 <= dep_dt.hour < 17),
        'is_evening': int(17 <= dep_dt.hour < 21), 'is_night': int(dep_dt.hour >= 21 or dep_dt.hour < 5),
        'is_peak_hour': int((6 <= dep_dt.hour <= 9) or (16 <= dep_dt.hour <= 19)),
        'is_weekend': int(dep_dt.weekday() >= 5), 'is_holiday_period': 0,
        'distance': distance, 'crs_elapsed_time': elapsed_time,
        'is_short_haul': int(distance < 500), 'is_medium_haul': int(500 <= distance < 1500), 'is_long_haul': int(distance >= 1500),
        'origin_is_hub': int(origin in MAJOR_HUBS), 'dest_is_hub': int(dest in MAJOR_HUBS),
        'op_unique_carrier': carrier, 'origin': origin, 'dest': dest,
    }
    defaults = {'temperature_2m': 15, 'relative_humidity_2m': 50, 'precipitation': 0, 'rain': 0, 'snowfall': 0, 'weather_code': 0, 'wind_speed_10m': 10, 'wind_gusts_10m': 15}
    for prefix in ['origin', 'dest']:
        for k, v in defaults.items():
            features[f'{prefix}_{k}'] = weather.get(f'{prefix}_{k}', v)
    features['origin_is_severe_weather'] = int(features['origin_weather_code'] >= 95 or features['origin_snowfall'] > 0)
    features['dest_is_severe_weather'] = int(features['dest_weather_code'] >= 95 or features['dest_snowfall'] > 0)
    features['any_severe_weather'] = int(features['origin_is_severe_weather'] or features['dest_is_severe_weather'])
    features['temp_diff'] = abs(features['origin_temperature_2m'] - features['dest_temperature_2m'])
    features['origin_high_wind'] = int(features['origin_wind_speed_10m'] > 30)
    features['dest_high_wind'] = int(features['dest_wind_speed_10m'] > 30)
    return features

def predict(payload):
    start = time.time()
    features = build_features(payload)
    X = pd.DataFrame([features])[artifacts['features']]
    for col in artifacts['categorical']:
        X[col] = X[col].astype('category')
    proba = model.predict(X)[0]
    pred_class = int(np.argmax(proba))
    latency_ms = (time.time() - start) * 1000
    return pred_class, artifacts['classes'][pred_class], {artifacts['classes'][i]: float(proba[i]) for i in range(5)}, latency_ms

def main():
    print("Worker starting...")
    consumer = KafkaConsumer(
        "inference_requests",
        bootstrap_servers=KAFKA_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode()),
        auto_offset_reset="earliest",
        group_id="ml_worker_group"
    )
    producer = KafkaProducer(bootstrap_servers=KAFKA_SERVERS, value_serializer=lambda v: json.dumps(v).encode())
    conn = psycopg2.connect(DATABASE_URL)
    print("Worker ready, consuming...")
    
    for msg in consumer:
        data = msg.value
        request_id = data['request_id']
        payload = data['payload']
        try:
            pred_class, pred_label, proba, latency_ms = predict(payload)
            cur = conn.cursor()
            cur.execute("INSERT INTO prediction_result (request_id, predicted_class, predicted_label, proba_json, model_version, latency_ms) VALUES (%s,%s,%s,%s,%s,%s)",
                        (request_id, pred_class, pred_label, json.dumps(proba), "v1", latency_ms))
            conn.commit()
            cur.close()
            producer.send("inference_results", {"request_id": request_id, "predicted_class": pred_class, "predicted_label": pred_label, "created_at": datetime.utcnow().isoformat()})
            print(f"Processed {request_id}: {pred_label}")
        except Exception as e:
            print(f"Error processing {request_id}: {e}")
            conn.rollback()

if __name__ == "__main__":
    main()

