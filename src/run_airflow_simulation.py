import pandas as pd, sqlite3, os

DB_PATH = "data/stream_events.db"
STREAM_FILE = "data/events_stream.csv"
SUMMARY_FILE = "data/summary_airflow.csv"

os.makedirs("data", exist_ok=True)

# Загрузка "партии" событий (как таск Airflow)
df = pd.read_csv(STREAM_FILE)
with sqlite3.connect(DB_PATH) as conn:
    df.to_sql("events", conn, if_exists="append", index=False)
    df_all = pd.read_sql("SELECT * FROM events", conn)

# Агрегация (как второй таск Airflow)
summary = (
    df_all.groupby("event_type")["value"]
          .sum()
          .reset_index()
          .sort_values("value", ascending=False)
)
summary.to_csv(SUMMARY_FILE, index=False)

print("✅ Loaded:", len(df))
print("📊 Summary:\n", summary)
