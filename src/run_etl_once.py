import pandas as pd
import sqlite3
import os

DB_PATH = "data/events.db"
STREAM_FILE = "data/events_stream.csv"
SUMMARY_CSV = "data/summary_by_event.csv"

def main():
    os.makedirs("data", exist_ok=True)

    if not os.path.exists(STREAM_FILE):
        raise FileNotFoundError(f"{STREAM_FILE} not found")
    df_stream = pd.read_csv(STREAM_FILE)

    with sqlite3.connect(DB_PATH) as conn:
        df_stream.to_sql("events", conn, if_exists="append", index=False)
        df_all = pd.read_sql("SELECT * FROM events", conn)

    summary = (
        df_all.groupby("event_type")["value"]
        .sum()
        .reset_index()
        .sort_values("value", ascending=False)
    )
    summary.to_csv(SUMMARY_CSV, index=False)

    print("✅ Loaded rows:", len(df_stream))
    print("📊 Summary:")
    print(summary)

if __name__ == "__main__":
    main()
