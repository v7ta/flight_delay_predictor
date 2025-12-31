# Сервис прогнозирования задержек авиарейсов

## Бизнес-задача

Предсказание степени задержки или отмены авиарейса на основе параметров рейса и погодных условий. Позволяет пассажирам выбирать рейсы с минимальным риском, а авиакомпаниям — проактивно управлять расписанием.

## Данные

| Параметр | Значение |
|----------|----------|
| Источник | US DOT + Open-Meteo API |
| Объём | 7,079,081 рейсов (2024) |
| Аэропорты | 50 крупнейших США |
| Хабы | ATL, ORD, DFW, DEN, LAX, JFK, SFO, LAS, SEA, PHX, MIA, CLT, EWR, MCO, BOS |
| Перевозчики | AA, DL, UA, WN, AS, B6, NK, F9, G4, HA |
| Признаки | 43 (время, расстояние, хабы, погода) |

## Модель

| Параметр | Значение |
|----------|----------|
| Алгоритм | LightGBM (GBDT, multiclass) |
| Классы | 5 (On Time, Moderate, Significant, Major, Cancelled) |
| Accuracy | 70% |
| F1 Weighted | 0.75 |
| Adjacent Accuracy | 89% |

## Стек технологий

| Компонент | Технология |
|-----------|------------|
| ML API | FastAPI 0.109 + LightGBM 4.3 |
| Async Worker | Python + Kafka 3.7 |
| База данных | PostgreSQL 15 |
| ETL | Apache Airflow 2.8 |
| UI | Streamlit 1.31 |
| Мониторинг | Grafana 10.2 |
| Контейнеризация | Docker Compose v2 |

## Метрики производительности

| Метрика | Значение |
|---------|----------|
| Latency (sync) | ~400 ms |
| Throughput | ~2.5 req/s |
| Cold start | ~3 sec |

## Выполненные требования

**Базовые (6/6):** ML-сервис, PostgreSQL, Airflow ETL, Kafka, Streamlit UI, Grafana

**Повышенной сложности (2/5):** Инференс через брокер сообщений (Kafka) + ETL-витрины по расписанию (Airflow DAG)

## Запуск

```bash
docker compose up -d --build
```

| Сервис | URL |
|--------|-----|
| UI | http://localhost:8501 |
| API | http://localhost:8000/docs |
| Airflow | http://localhost:8080 |
| Grafana | http://localhost:3000 |
