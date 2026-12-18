import sqlite3

import pandas as pd

import config
from log_setup import get_logger

log = get_logger("load")

CREATE = """
CREATE TABLE IF NOT EXISTS gold_air_quality (
    sensor             TEXT    NOT NULL,
    day                TEXT    NOT NULL,
    city               TEXT    NOT NULL,
    avg_temp_c         REAL    NOT NULL,
    max_pm25           REAL    NOT NULL,
    hours_pm25_over_35 INTEGER NOT NULL,
    loaded_at          TEXT    NOT NULL,
    PRIMARY KEY (sensor, day)
)
"""

UPSERT = """
INSERT INTO gold_air_quality (sensor, day, city, avg_temp_c, max_pm25, hours_pm25_over_35, loaded_at)
VALUES (:sensor, :day, :city, :avg_temp_c, :max_pm25, :hours_pm25_over_35, datetime('now'))
ON CONFLICT (sensor, day) DO UPDATE SET
    city = excluded.city,
    avg_temp_c = excluded.avg_temp_c,
    max_pm25 = excluded.max_pm25,
    hours_pm25_over_35 = excluded.hours_pm25_over_35,
    loaded_at = excluded.loaded_at
"""


def connect():
    config.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    # bir nece Airflow prosesi eyni anda yaza biler, ona gore timeout
    conn = sqlite3.connect(config.DB_PATH, timeout=30)
    conn.execute(CREATE)
    return conn


def load_day(day):
    gold = pd.read_parquet(config.GOLD / f"day={day}" / "gold.parquet")
    rows = [
        {
            "sensor": str(r.sensor),
            "day": str(r.day),
            "city": str(r.city),
            "avg_temp_c": float(r.avg_temp_c),
            "max_pm25": float(r.max_pm25),
            "hours_pm25_over_35": int(r.hours_pm25_over_35),
        }
        for r in gold.itertuples(index=False)
    ]
    with connect() as conn:
        conn.executemany(UPSERT, rows)
        total = conn.execute("SELECT COUNT(*) FROM gold_air_quality").fetchone()[0]
    log.info("LOAD_DONE day=%s upserted=%s table_rows=%s", day, len(rows), total)
    return {"day": day, "upserted": len(rows), "table_rows": total}


def count_rows():
    with connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM gold_air_quality").fetchone()[0]


if __name__ == "__main__":
    import logging
    import sys

    logging.getLogger("load").addHandler(logging.StreamHandler())
    print(load_day(sys.argv[1]))
