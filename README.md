# ✈️ Flight Delay Prediction Service

A production-ready ML system that predicts flight delays and cancellations for US domestic flights using real-time weather data. Built with a modern MLOps stack featuring async processing, automated ETL pipelines, and comprehensive monitoring.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![LightGBM](https://img.shields.io/badge/LightGBM-4.3-green)
![FastAPI](https://img.shields.io/badge/FastAPI-0.109-teal)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

## 🎯 Problem & Solution

Flight delays cost airlines billions annually and cause significant passenger frustration. This service predicts the likelihood and severity of delays before departure, enabling:

- **Passengers** — Choose flights with minimal delay risk when booking
- **Airlines** — Proactive passenger communication and schedule optimization  
- **Airports** — Better terminal and staff capacity planning
- **Insurance** — Accurate risk assessment for delay coverage products

### Prediction Classes

| Class | Description | Distribution |
|-------|-------------|--------------|
| ✅ On Time | Delay ≤30 min | 85% |
| ⚠️ Moderate | 30-60 min delay | 6% |
| 🟠 Significant | 60-120 min delay | 4% |
| 🔴 Major | >2 hour delay | 3% |
| ❌ Cancelled | Flight cancelled | 1.4% |

## 🏗️ Architecture

```
┌─────────────┐     ┌──────────────┐     ┌──────────────┐
│  Streamlit  │────▶│   FastAPI    │────▶│  PostgreSQL  │
│     UI      │     │   ML API     │     │              │
└─────────────┘     └──────┬───────┘     └──────▲───────┘
                           │                    │
                           ▼                    │
                    ┌──────────────┐            │
                    │    Kafka     │            │
                    │   (KRaft)    │            │
                    └──────┬───────┘            │
                           │                    │
                           ▼                    │
                    ┌──────────────┐            │
                    │  ML Worker   │────────────┘
                    │  (Consumer)  │
                    └──────────────┘

┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   Airflow    │────▶│  PostgreSQL  │◀────│   Grafana    │
│  Scheduler   │     │   (Metrics)  │     │  Dashboards  │
└──────────────┘     └──────────────┘     └──────────────┘
```

### Components

| Service | Technology | Purpose |
|---------|------------|---------|
| **ML API** | FastAPI + Uvicorn | REST API for sync/async predictions |
| **ML Worker** | Python + Kafka Consumer | Async inference processing |
| **Database** | PostgreSQL 15 | Predictions, weather cache, metrics |
| **Message Broker** | Apache Kafka (KRaft) | Async request queue |
| **Scheduler** | Apache Airflow | ETL pipelines and data aggregation |
| **UI** | Streamlit | Interactive prediction interface |
| **Monitoring** | Grafana | Real-time dashboards and metrics |

## 📊 Model Details

### Training Data
- **Source:** US Department of Transportation
- **Volume:** 7,079,081 domestic flights (2024)
- **Split:** Train (Jan-Sep) / Validation (Oct) / Test (Nov-Dec)
- **Weather:** Real-time data from Open-Meteo API (free, no key required)

### Coverage
- **50 airports** — All major US hubs including ATL, ORD, DFW, DEN, LAX, JFK, SFO, SEA, MIA, BOS
- **10 carriers** — AA, DL, UA, WN, AS, B6, NK, F9, G4, HA

### Features (43 total)

| Category | Features |
|----------|----------|
| Temporal | month, day, weekday, hour, time periods (morning/afternoon/evening/night) |
| Calendar | weekend flag, holiday periods, peak hours |
| Geographic | distance, origin/destination hub status, haul category |
| Weather (origin) | temperature, humidity, precipitation, rain, snow, wind speed, gusts |
| Weather (dest) | temperature, humidity, precipitation, rain, snow, wind speed, gusts |
| Derived | severe weather flags, temperature differential, high wind indicators |
| Categorical | carrier, origin airport, destination airport |

### Performance Metrics

| Metric | Value |
|--------|-------|
| Accuracy | 70% |
| F1 (Weighted) | 0.75 |
| F1 (Macro) | 0.24 |
| Adjacent Accuracy | 89% |
| Inference Latency | ~400ms |

> **Note:** The imbalanced class distribution (85% on-time) affects macro F1. The 89% adjacent accuracy shows the model rarely makes severe misclassifications.

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose v2
- 4GB+ available RAM

### Launch

```bash
git clone https://github.com/yourusername/flight-delay-predictor.git
cd flight-delay-predictor
docker compose up -d --build
```

Wait ~2 minutes for all services to initialize.

### Access Points

| Service | URL | Credentials |
|---------|-----|-------------|
| **Web UI** | http://localhost:8501 | — |
| **API Docs** | http://localhost:8000/docs | — |
| **Airflow** | http://localhost:8080 | admin / admin |
| **Grafana** | http://localhost:3000 | admin / admin |

## 📡 API Reference

### Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/predict` | Synchronous prediction (~400ms) |
| `POST` | `/predict_async` | Async prediction via Kafka |
| `GET` | `/predictions?limit=N` | Prediction history |
| `GET` | `/healthz` | Health check |

### Example Request

```bash
curl -X POST http://localhost:8000/predict \
  -H "Content-Type: application/json" \
  -d '{
    "origin": "ATL",
    "dest": "LAX",
    "carrier": "DL",
    "dep_dt": "2025-01-15T08:00:00",
    "arr_dt": "2025-01-15T12:00:00",
    "distance": 1950,
    "elapsed_time": 240
  }'
```

### Example Response

```json
{
  "request_id": "62b6705d-1f77-4360-916f-cf73831fabbb",
  "predicted_class": 0,
  "predicted_label": "On Time (≤30min)",
  "probabilities": {
    "On Time (≤30min)": 0.706,
    "Moderate (30-60min)": 0.156,
    "Significant (60-120min)": 0.073,
    "Major (>120min)": 0.063,
    "Cancelled": 0.003
  }
}
```

## 🔄 ETL Pipelines

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `daily_metrics` | Daily at 1 AM | Aggregate predictions into daily metrics |
| `weather_warmup` | Every 6 hours | Pre-cache weather forecasts for major hubs |

## 🗄️ Database Schema

| Table | Purpose |
|-------|---------|
| `prediction_request` | Input parameters for each prediction |
| `prediction_result` | Model outputs with probabilities and latency |
| `weather_hourly` | Cached weather data by airport |
| `metrics_daily` | Aggregated daily statistics for monitoring |

## 🛠️ Tech Stack

| Layer | Technology | Version |
|-------|------------|---------|
| ML Framework | LightGBM | 4.3.0 |
| API Framework | FastAPI + Uvicorn | 0.109.0 |
| Database | PostgreSQL | 15 (Alpine) |
| Message Broker | Apache Kafka | 3.7.0 (KRaft) |
| Orchestration | Apache Airflow | 2.8.1 |
| UI Framework | Streamlit | 1.31.0 |
| Monitoring | Grafana | 10.2.3 |
| Containerization | Docker Compose | v2 |
| Runtime | Python | 3.11 |

## 📁 Project Structure

```
flight_delay_predictor/
├── docker-compose.yml          # Container orchestration
├── models/
│   ├── flight_delay_model.txt  # Trained LightGBM model
│   ├── artifacts.pkl           # Feature encoders & metadata
│   └── feature_importance.csv  # Feature rankings
├── notebooks/
│   └── main.ipynb              # Training & analysis notebook
├── services/
│   ├── ml_api/                 # FastAPI prediction service
│   ├── ml_worker/              # Kafka consumer worker
│   ├── ui/                     # Streamlit web interface
│   └── airflow/dags/           # ETL pipeline definitions
└── infra/
    ├── postgres/init/          # Database schema
    └── grafana/provisioning/   # Dashboard configurations
```

## 📈 Future Improvements

- [ ] Model retraining pipeline with MLflow tracking
- [ ] A/B testing framework for model versions
- [ ] Real-time flight status integration
- [ ] Push notifications for delay alerts
- [ ] Kubernetes deployment manifests