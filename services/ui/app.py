import os
import streamlit as st
import requests
import pandas as pd
from datetime import datetime, timedelta

API_URL = os.getenv("API_URL", "http://localhost:8000")

st.set_page_config(page_title="Flight Delay Predictor", layout="wide")

st.markdown("""
<style>
    .stApp {background-color: #0e1117}
    .prediction-card {padding: 1.5rem; border-radius: 8px; background: #1a1d24; margin: 1rem 0}
    .class-0 {border-left: 4px solid #22c55e}
    .class-1 {border-left: 4px solid #eab308}
    .class-2 {border-left: 4px solid #f97316}
    .class-3 {border-left: 4px solid #ef4444}
    .class-4 {border-left: 4px solid #8b5cf6}
</style>
""", unsafe_allow_html=True)

st.title("Flight Delay Prediction")

AIRPORTS = ['ATL', 'ORD', 'DFW', 'DEN', 'LAX', 'JFK', 'SFO', 'LAS', 'SEA', 'PHX', 'MIA', 'CLT', 'EWR', 'MCO', 'BOS', 'LGA', 'DTW', 'MSP', 'IAH', 'SLC', 'PHL', 'BNA', 'BWI', 'SAN', 'FLL', 'AUS', 'MDW', 'TPA', 'DAL', 'STL', 'HNL', 'RDU', 'PDX', 'HOU', 'SMF', 'IAD', 'SJC', 'MSY', 'MCI', 'IND', 'PIT', 'SNA', 'CMH', 'SAT', 'OAK', 'CVG', 'CLE', 'SJU', 'RSW', 'DCA']
CARRIERS = ['AA', 'DL', 'UA', 'WN', 'AS', 'B6', 'NK', 'F9', 'G4', 'HA']

col1, col2 = st.columns(2)

with col1:
    st.subheader("Flight Details")
    origin = st.selectbox("Origin", AIRPORTS, index=0)
    dest = st.selectbox("Destination", AIRPORTS, index=4)
    carrier = st.selectbox("Carrier", CARRIERS, index=0)
    dep_date = st.date_input("Departure Date", datetime.now().date() + timedelta(days=1))
    dep_time = st.time_input("Departure Time", datetime.strptime("08:00", "%H:%M").time())
    distance = st.number_input("Distance (miles)", min_value=100, max_value=5000, value=2000)
    elapsed_time = st.number_input("Flight Duration (min)", min_value=30, max_value=600, value=240)
    async_mode = st.checkbox("Async Mode")
    
    if st.button("Predict", type="primary"):
        dep_dt = datetime.combine(dep_date, dep_time)
        arr_dt = dep_dt + timedelta(minutes=elapsed_time)
        payload = {
            "origin": origin, "dest": dest, "carrier": carrier,
            "dep_dt": dep_dt.isoformat(), "arr_dt": arr_dt.isoformat(),
            "distance": distance, "elapsed_time": elapsed_time
        }
        try:
            endpoint = "/predict_async" if async_mode else "/predict"
            resp = requests.post(f"{API_URL}{endpoint}", json=payload, timeout=30)
            if resp.status_code == 200:
                result = resp.json()
                if async_mode:
                    st.success(f"Request queued: {result['request_id']}")
                else:
                    cls = result['predicted_class']
                    st.markdown(f"""
                    <div class="prediction-card class-{cls}">
                        <h3>{result['predicted_label']}</h3>
                        <p>Request ID: {result['request_id']}</p>
                    </div>
                    """, unsafe_allow_html=True)
                    proba_df = pd.DataFrame([result['probabilities']])
                    st.bar_chart(proba_df.T)
            else:
                st.error(f"Error: {resp.text}")
        except Exception as e:
            st.error(f"Connection error: {e}")

with col2:
    st.subheader("Prediction History")
    if st.button("Refresh"):
        st.rerun()
    try:
        resp = requests.get(f"{API_URL}/predictions?limit=20", timeout=10)
        if resp.status_code == 200:
            history = resp.json()
            if history:
                df = pd.DataFrame(history)
                df = df[['origin', 'dest', 'carrier', 'predicted_label', 'latency_ms', 'created_at']]
                df.columns = ['From', 'To', 'Carrier', 'Prediction', 'Latency(ms)', 'Time']
                st.dataframe(df, use_container_width=True, hide_index=True)
            else:
                st.info("No predictions yet")
    except Exception as e:
        st.warning(f"Could not load history: {e}")

