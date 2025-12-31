CREATE TABLE IF NOT EXISTS prediction_request (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    origin VARCHAR(10) NOT NULL,
    dest VARCHAR(10) NOT NULL,
    carrier VARCHAR(10) NOT NULL,
    dep_dt TIMESTAMP NOT NULL,
    arr_dt TIMESTAMP NOT NULL,
    distance FLOAT NOT NULL,
    elapsed_time FLOAT NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS prediction_result (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id UUID REFERENCES prediction_request(id),
    predicted_class INT NOT NULL,
    predicted_label VARCHAR(50) NOT NULL,
    proba_json JSONB NOT NULL,
    model_version VARCHAR(50),
    latency_ms FLOAT,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS weather_hourly (
    id SERIAL PRIMARY KEY,
    airport VARCHAR(10) NOT NULL,
    ts_hour TIMESTAMP NOT NULL,
    temperature_2m FLOAT,
    relative_humidity_2m FLOAT,
    precipitation FLOAT,
    rain FLOAT,
    snowfall FLOAT,
    weather_code INT,
    wind_speed_10m FLOAT,
    wind_gusts_10m FLOAT,
    source VARCHAR(20) DEFAULT 'open-meteo',
    updated_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(airport, ts_hour)
);

CREATE TABLE IF NOT EXISTS metrics_daily (
    id SERIAL PRIMARY KEY,
    dt DATE NOT NULL UNIQUE,
    total_requests INT DEFAULT 0,
    class0_cnt INT DEFAULT 0,
    class1_cnt INT DEFAULT 0,
    class2_cnt INT DEFAULT 0,
    class3_cnt INT DEFAULT 0,
    class4_cnt INT DEFAULT 0,
    avg_latency_ms FLOAT,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_prediction_result_created ON prediction_result(created_at);
CREATE INDEX IF NOT EXISTS idx_weather_hourly_airport_ts ON weather_hourly(airport, ts_hour);
CREATE INDEX IF NOT EXISTS idx_metrics_daily_dt ON metrics_daily(dt);

