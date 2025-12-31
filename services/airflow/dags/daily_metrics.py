from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2

default_args = {"owner": "airflow", "retries": 1, "retry_delay": timedelta(minutes=5)}

def aggregate_metrics(**context):
    import os
    conn = psycopg2.connect(os.getenv("APP_DATABASE_URL", "postgresql://mlops:mlops@postgres:5432/mlops"))
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO metrics_daily (dt, total_requests, class0_cnt, class1_cnt, class2_cnt, class3_cnt, class4_cnt, avg_latency_ms, updated_at)
        SELECT 
            DATE(created_at) as dt,
            COUNT(*) as total_requests,
            SUM(CASE WHEN predicted_class = 0 THEN 1 ELSE 0 END) as class0_cnt,
            SUM(CASE WHEN predicted_class = 1 THEN 1 ELSE 0 END) as class1_cnt,
            SUM(CASE WHEN predicted_class = 2 THEN 1 ELSE 0 END) as class2_cnt,
            SUM(CASE WHEN predicted_class = 3 THEN 1 ELSE 0 END) as class3_cnt,
            SUM(CASE WHEN predicted_class = 4 THEN 1 ELSE 0 END) as class4_cnt,
            AVG(latency_ms) as avg_latency_ms,
            NOW()
        FROM prediction_result
        WHERE DATE(created_at) = CURRENT_DATE - INTERVAL '1 day'
        GROUP BY DATE(created_at)
        ON CONFLICT (dt) DO UPDATE SET
            total_requests = EXCLUDED.total_requests,
            class0_cnt = EXCLUDED.class0_cnt,
            class1_cnt = EXCLUDED.class1_cnt,
            class2_cnt = EXCLUDED.class2_cnt,
            class3_cnt = EXCLUDED.class3_cnt,
            class4_cnt = EXCLUDED.class4_cnt,
            avg_latency_ms = EXCLUDED.avg_latency_ms,
            updated_at = NOW()
    """)
    conn.commit()
    cur.close()
    conn.close()

with DAG("daily_metrics", default_args=default_args, schedule_interval="0 1 * * *", start_date=datetime(2024, 1, 1), catchup=False) as dag:
    PythonOperator(task_id="aggregate_metrics", python_callable=aggregate_metrics)

