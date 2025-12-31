# Сервис прогнозирования задержек авиарейсов

## Бизнес-задача и ценность

Предсказание степени задержки или отмены авиарейса на основе параметров рейса и погодных условий. Позволяет пассажирам выбирать рейсы с минимальным риском, а авиакомпаниям — проактивно управлять расписанием.

### Решение
Сервис предсказывает вероятность и степень задержки рейса по 5 классам:
- **On Time** — вовремя или задержка до 30 мин (85% рейсов)
- **Moderate** — задержка 30-60 мин (6%)
- **Significant** — задержка 60-120 мин (4%)
- **Major** — задержка более 2 часов (3%)
- **Cancelled** — отмена рейса (1.4%)

### Ценность для бизнеса
| Пользователь | Польза |
|--------------|--------|
| Пассажир | Выбор рейса с минимальным риском задержки при покупке билета |
| Авиакомпания | Проактивное информирование пассажиров, оптимизация расписания |
| Аэропорт | Планирование загрузки терминалов и персонала |
| Страховые компании | Оценка рисков для страхования задержек |

## Данные

### Обучающая выборка
- **Источник:** US Department of Transportation
- **Объём:** 7,079,081 рейсов внутренних авиалиний США за 2024 год
- **Разбиение:** Train (янв-сен) / Val (окт) / Test (ноя-дек)

### Аэропорты
Поддерживается 50 крупнейших аэропортов США с координатами для получения погоды:

**Крупнейшие хабы (15):** ATL, ORD, DFW, DEN, LAX, JFK, SFO, LAS, SEA, PHX, MIA, CLT, EWR, MCO, BOS

**Все аэропорты:** ATL, DFW, DEN, ORD, CLT, LAX, PHX, LAS, SEA, LGA, MCO, BOS, DCA, SFO, DTW, EWR, MSP, JFK, IAH, SLC, MIA, PHL, BNA, BWI, SAN, FLL, AUS, MDW, TPA, DAL, STL, HNL, RDU, PDX, HOU, SMF, IAD, SJC, MSY, MCI, IND, PIT, SNA, CMH, SAT, OAK, CVG, CLE, SJU, RSW

### Авиакомпании
10 крупнейших перевозчиков: AA, DL, UA, WN, AS, B6, NK, F9, G4, HA

### Погодные данные
- **Источник:** Open-Meteo API (бесплатный, без ключа)
- **Параметры:** температура, влажность, осадки, дождь, снег, код погоды, скорость ветра, порывы ветра
- **Режим:** исторические данные для обучения, прогноз для инференса

### Признаки модели (43 фичи)

| Группа | Признаки |
|--------|----------|
| Временные | month, day_of_month, day_of_week, dep_hour |
| Периоды дня | is_morning, is_afternoon, is_evening, is_night, is_peak_hour |
| Календарные | is_weekend, is_holiday_period |
| Географические | distance, origin_is_hub, dest_is_hub |
| Дальность | is_short_haul, is_medium_haul, is_long_haul |
| Погода (origin) | temperature, humidity, precipitation, rain, snowfall, weather_code, wind_speed, wind_gusts |
| Погода (dest) | temperature, humidity, precipitation, rain, snowfall, weather_code, wind_speed, wind_gusts |
| Производные | origin_is_severe_weather, dest_is_severe_weather, any_severe_weather, temp_diff, origin_high_wind, dest_high_wind |
| Категориальные | op_unique_carrier, origin, dest |

## Модель

| Параметр | Значение |
|----------|----------|
| Алгоритм | LightGBM (GBDT) |
| Задача | Multiclass classification (5 классов) |
| num_leaves | 64 |
| max_depth | 8 |
| learning_rate | 0.05 |
| Балансировка | class_weight='balanced' |
| Early stopping | 30 rounds |
| Best iteration | 485 |

### Метрики на тесте (ноябрь-декабрь)

| Метрика | Значение |
|---------|----------|
| Accuracy | 0.70 |
| F1 Weighted | 0.75 |
| F1 Macro | 0.24 |
| Cohen's Kappa | 0.10 |
| Adjacent Accuracy | 0.89 |

## Архитектура

```
┌─────────┐     ┌──────────────┐     ┌──────────┐
│   UI    │────▶│   ML API     │────▶│ Postgres │
│Streamlit│     │   FastAPI    │     │          │
└─────────┘     └──────┬───────┘     └────▲─────┘
                       │                  │
                       ▼                  │
                ┌──────────────┐          │
                │    Kafka     │          │
                └──────┬───────┘          │
                       │                  │
                       ▼                  │
                ┌──────────────┐          │
                │  ML Worker   │──────────┘
                └──────────────┘

┌──────────┐     ┌──────────┐
│ Airflow  │────▶│ Postgres │◀────┌─────────┐
│   ETL    │     │          │     │ Grafana │
└──────────┘     └──────────┘     └─────────┘
```

## Технический стек

| Компонент | Технология | Версия |
|-----------|------------|--------|
| ML Framework | LightGBM | 4.3.0 |
| API | FastAPI + Uvicorn | 0.109.0 |
| База данных | PostgreSQL | 15-alpine |
| Брокер | Apache Kafka (KRaft) | 3.7.0 |
| ETL | Apache Airflow | 2.8.1 |
| UI | Streamlit | 1.31.0 |
| Мониторинг | Grafana | 10.2.3 |
| Контейнеризация | Docker Compose | v2 |
| Python | 3.11 | slim |

## Сервисы

| Сервис | Порт | Описание |
|--------|------|----------|
| UI (Streamlit) | 8501 | Веб-интерфейс для предсказаний |
| ML API (FastAPI) | 8000 | REST API с OpenAPI документацией |
| Airflow | 8080 | Оркестрация DAG (admin/admin) |
| Grafana | 3000 | Дашборды мониторинга (admin/admin) |
| Postgres | 5432 | База данных |
| Kafka | 9092 | Брокер сообщений |

## База данных (PostgreSQL)

| Таблица | Назначение |
|---------|------------|
| prediction_request | Входные параметры запросов |
| prediction_result | Результаты предсказаний с вероятностями |
| weather_hourly | Кэш погодных данных по аэропортам |
| metrics_daily | Агрегированные метрики по дням |

## ETL (Airflow DAGs)

| DAG | Расписание | Назначение |
|-----|------------|------------|
| daily_metrics | 0 1 * * * | Агрегация prediction_result → metrics_daily |
| weather_warmup | 0 */6 * * * | Прогрев кэша погоды для 15 хабов на 72ч вперёд |

## Быстрый старт

```bash
docker compose up -d --build
```

Подождите ~2 минуты для запуска всех сервисов:

- UI: http://localhost:8501
- API Docs: http://localhost:8000/docs
- Airflow: http://localhost:8080
- Grafana: http://localhost:3000

## API

| Метод | Endpoint | Описание |
|-------|----------|----------|
| POST | `/predict` | Синхронный прогноз (~400ms) |
| POST | `/predict_async` | Асинхронный прогноз через Kafka |
| GET | `/predictions?limit=N` | История предсказаний |
| GET | `/healthz` | Проверка здоровья |

### Пример запроса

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

### Пример ответа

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

## Выполненные требования

### Базовые (6/6)
- ML-сервис (FastAPI инференс)
- База данных (PostgreSQL)
- Шедулер с ETL (Airflow DAG-и)
- Брокер сообщений (Kafka)
- Простой UI (Streamlit)
- Мониторинг (Grafana)

### Повышенной сложности (2/5)
- (4) Сервис инференса в связке с брокером сообщений
- (5) Использование БД с ETL/оркестратором
