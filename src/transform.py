import json
import os

import pandas as pd

import config
from log_setup import get_logger

log = get_logger("transform")


def read_bronze(day):
    folder = config.BRONZE / day
    files = sorted(folder.glob("page_*.json"), key=lambda p: int(p.stem.split("_")[1]))
    if not files:
        raise FileNotFoundError(f"Bronze bos: {folder}")
    records = []
    for f in files:
        records.extend(json.loads(f.read_text(encoding="utf-8"))["items"])
    return records


def to_silver(day):
    df = pd.DataFrame(read_bronze(day))
    df["sensor"] = df["sensor"].astype("string")
    df["city"] = df["city"].astype("string")
    df["ts"] = pd.to_datetime(df["ts"])
    df["temp_c"] = df["temp_c"].astype("float64")
    df["pm25"] = df["pm25"].astype("float64")
    # keyfiyyet yoxlamasi: tekrar yoxdur, her sensor ucun 24 saat var
    if df.duplicated(["sensor", "ts"]).any():
        raise ValueError(f"Tekrar olunan (sensor, ts) var: {day}")
    per_sensor = df.groupby("sensor").size()
    if (per_sensor != 24).any():
        raise ValueError(f"Natamam data: {per_sensor.to_dict()}")
    out_dir = config.SILVER / f"day={day}"
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp, final = out_dir / "readings.parquet.tmp", out_dir / "readings.parquet"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, final)
    log.info("SILVER_DONE day=%s rows=%s sensors=%s", day, len(df), len(per_sensor))
    return df


def to_gold(day, silver):
    g = (
        silver.assign(over=silver["pm25"] > config.PM25_LIMIT)
        .groupby("sensor", as_index=False)
        .agg(
            city=("city", "first"),
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            hours_pm25_over_35=("over", "sum"),
        )
    )
    g["avg_temp_c"] = g["avg_temp_c"].round(2)
    g["hours_pm25_over_35"] = g["hours_pm25_over_35"].astype(int)
    g.insert(1, "day", day)
    out_dir = config.GOLD / f"day={day}"
    out_dir.mkdir(parents=True, exist_ok=True)
    g.to_parquet(out_dir / "gold.parquet", index=False)
    log.info("GOLD_DONE day=%s rows=%s", day, len(g))
    return g


def transform_day(day):
    silver = to_silver(day)
    gold = to_gold(day, silver)
    return {"day": day, "silver_rows": len(silver), "gold_rows": len(gold)}


if __name__ == "__main__":
    import logging
    import sys

    logging.getLogger("transform").addHandler(logging.StreamHandler())
    print(transform_day(sys.argv[1]))
