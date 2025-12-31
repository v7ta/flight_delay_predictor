import os, json, uuid, time
from datetime import datetime
from typing import Optional
import numpy as np
import pandas as pd
import lightgbm as lgb
import joblib
import psycopg2
from psycopg2.extras import RealDictCursor
import requests
from kafka import KafkaProducer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Flight Delay Prediction API", version="1.0.0")

MODEL_PATH = "/app/models/flight_delay_model.txt"
ARTIFACTS_PATH = "/app/models/artifacts.pkl"
DATABASE_URL = os.getenv("DATABASE_URL")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

model = None
artifacts = None
producer = None

class PredictRequest(BaseModel):
    origin: str
    dest: str
    carrier: str
    dep_dt: datetime
    arr_dt: datetime
    distance: float
    elapsed_time: float

class PredictResponse(BaseModel):
    request_id: str
    predicted_class: int
    predicted_label: str
    probabilities: dict

def get_db():
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)

def get_forecast_weather(lat, lon):
    params = {"latitude": lat, "longitude": lon,
              "hourly": ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "snowfall", "weather_code", "wind_speed_10m", "wind_gusts_10m"],
              "timezone": "America/New_York"}
    return requests.get("https://api.open-meteo.com/v1/forecast", params=params, timeout=10).json()

def build_features(req: PredictRequest):
    weather = {}
    for loc, dt, prefix in [(req.origin, req.dep_dt, 'origin'), (req.dest, req.arr_dt, 'dest')]:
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
    
    MAJOR_HUBS = ['ATL', 'ORD', 'DFW', 'DEN', 'LAX', 'JFK', 'SFO', 'LAS', 'SEA', 'PHX', 'MIA', 'CLT', 'EWR', 'MCO', 'BOS']
    dep_dt = req.dep_dt
    features = {
        'month': dep_dt.month, 'day_of_month': dep_dt.day, 'day_of_week': dep_dt.weekday() + 1, 'dep_hour': dep_dt.hour,
        'is_morning': int(5 <= dep_dt.hour < 12), 'is_afternoon': int(12 <= dep_dt.hour < 17),
        'is_evening': int(17 <= dep_dt.hour < 21), 'is_night': int(dep_dt.hour >= 21 or dep_dt.hour < 5),
        'is_peak_hour': int((6 <= dep_dt.hour <= 9) or (16 <= dep_dt.hour <= 19)),
        'is_weekend': int(dep_dt.weekday() >= 5), 'is_holiday_period': 0,
        'distance': req.distance, 'crs_elapsed_time': req.elapsed_time,
        'is_short_haul': int(req.distance < 500), 'is_medium_haul': int(500 <= req.distance < 1500), 'is_long_haul': int(req.distance >= 1500),
        'origin_is_hub': int(req.origin in MAJOR_HUBS), 'dest_is_hub': int(req.dest in MAJOR_HUBS),
        'op_unique_carrier': req.carrier, 'origin': req.origin, 'dest': req.dest,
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

def predict_internal(req: PredictRequest):
    start = time.time()
    features = build_features(req)
    X = pd.DataFrame([features])[artifacts['features']]
    for col in artifacts['categorical']:
        X[col] = X[col].astype('category')
    proba = model.predict(X)[0]
    pred_class = int(np.argmax(proba))
    latency_ms = (time.time() - start) * 1000
    return pred_class, artifacts['classes'][pred_class], {artifacts['classes'][i]: float(proba[i]) for i in range(5)}, latency_ms

@app.on_event("startup")
def startup():
    global model, artifacts, producer
    model = lgb.Booster(model_file=MODEL_PATH)
    artifacts = joblib.load(ARTIFACTS_PATH)
    try:
        producer = KafkaProducer(bootstrap_servers=KAFKA_SERVERS, value_serializer=lambda v: json.dumps(v).encode())
    except:
        producer = None

@app.get("/healthz")
def healthz():
    return {"status": "ok"}

@app.post("/predict", response_model=PredictResponse)
def predict(req: PredictRequest):
    request_id = str(uuid.uuid4())
    pred_class, pred_label, proba, latency_ms = predict_internal(req)
    conn = get_db()
    cur = conn.cursor()
    cur.execute("INSERT INTO prediction_request (id, origin, dest, carrier, dep_dt, arr_dt, distance, elapsed_time) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (request_id, req.origin, req.dest, req.carrier, req.dep_dt, req.arr_dt, req.distance, req.elapsed_time))
    cur.execute("INSERT INTO prediction_result (request_id, predicted_class, predicted_label, proba_json, model_version, latency_ms) VALUES (%s,%s,%s,%s,%s,%s)",
                (request_id, pred_class, pred_label, json.dumps(proba), "v1", latency_ms))
    conn.commit()
    cur.close()
    conn.close()
    return PredictResponse(request_id=request_id, predicted_class=pred_class, predicted_label=pred_label, probabilities=proba)

@app.post("/predict_async")
def predict_async(req: PredictRequest):
    if not producer:
        raise HTTPException(status_code=503, detail="Kafka unavailable")
    request_id = str(uuid.uuid4())
    conn = get_db()
    cur = conn.cursor()
    cur.execute("INSERT INTO prediction_request (id, origin, dest, carrier, dep_dt, arr_dt, distance, elapsed_time) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (request_id, req.origin, req.dest, req.carrier, req.dep_dt, req.arr_dt, req.distance, req.elapsed_time))
    conn.commit()
    cur.close()
    conn.close()
    producer.send("inference_requests", {"request_id": request_id, "payload": req.model_dump(mode="json")})
    return {"request_id": request_id, "status": "queued"}

@app.get("/predictions")
def get_predictions(limit: int = 50):
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""SELECT r.id, r.origin, r.dest, r.carrier, r.dep_dt, p.predicted_class, p.predicted_label, p.proba_json, p.latency_ms, p.created_at
                   FROM prediction_request r JOIN prediction_result p ON r.id = p.request_id ORDER BY p.created_at DESC LIMIT %s""", (limit,))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return [dict(row) for row in rows]

