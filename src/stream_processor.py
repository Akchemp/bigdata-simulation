import time
import pandas as pd
import sqlite3

DB_PATH = "data/events.db"
STREAM_FILE = "data/events_stream.csv"

def process_stream():
    print("🚀 Запуск обработки потока данных (имитация Kafka → Spark)")

    conn = sqlite3.connect(DB_PATH)
    df_stream = pd.read_csv(STREAM_FILE)

    for _, row in df_stream.iterrows():
        # "Реальный" поток: поступает по одному событию
        time.sleep(0.5)
        event = pd.DataFrame([row])
        event.to_sql("events", conn, if_exists="append", index=False)
        print(f"✅ Получено событие: {row.event_type} от user_id={row.user_id}")

    print("\n📊 Итоговая агрегация (Spark → DB)")
    df_all = pd.read_sql("SELECT * FROM events", conn)
    summary = df_all.groupby("event_type")["value"].sum().reset_index()
    print(summary)

    conn.close()
    print("\n🏁 Поток завершён и сохранён в data/events.db")

if __name__ == "__main__":
    process_stream()

