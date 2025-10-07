from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
import pandas as pd
import sqlite3
import os

DB_PATH = os.getenv("DB_PATH", "data/events.db")
STREAM_FILE = os.getenv("STREAM_FILE", "data/events_stream.csv")
SUMMARY_CSV = os.getenv("SUMMARY_CSV", "data/summary_by_event.csv")

default_args = {
    "owner": "andrey",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="events_stream_etl",
    start_date=datetime(2025, 10, 8),
    schedule_interval="@daily",  # для демо: раз в день
    catchup=False,
    default_args=default_args,
    tags=["etl", "demo", "sqlite", "pandas"],
) as dag:

    @task(task_id="load_events_to_db")
    def load_events_to_db():
        os.makedirs("data", exist_ok=True)
        if not os.path.exists(STREAM_FILE):
            raise FileNotFoundError(f"{STREAM_FILE} not found")
        df_stream = pd.read_csv(STREAM_FILE)
        with sqlite3.connect(DB_PATH) as conn:
            df_stream.to_sql("events", conn, if_exists="append", index=False)
        return len(df_stream)

    @task(task_id="aggregate_summary")
    def aggregate_summary():
        with sqlite3.connect(DB_PATH) as conn:
            df_all = pd.read_sql("SELECT * FROM events", conn)
        summary = (
            df_all.groupby("event_type")["value"]
            .sum()
            .reset_index()
            .sort_values("value", ascending=False)
        )
        summary.to_csv(SUMMARY_CSV, index=False)
        return summary.to_dict(orient="records")

    rows = load_events_to_db()
    agg = aggregate_summary()
    rows >> agg
