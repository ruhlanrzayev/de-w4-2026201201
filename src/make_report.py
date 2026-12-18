import json
import re
import sqlite3
from collections import Counter

import config

LOG = config.LOG_FILE.read_text(encoding="utf-8")


def log_stats():
    statuses = Counter(re.findall(r"RESPONSE status=(\S+)", LOG))
    waits = [float(w) for w in re.findall(r"RETRY .* wait=([\d.]+)", LOG)]
    return {
        "requests": len(re.findall(r"\bREQUEST ", LOG)),
        "statuses": dict(statuses),
        "retries": len(waits),
        "longest_wait": max(waits) if waits else 0.0,
        "total_wait": sum(waits),
        "giveups": len(re.findall(r"\bGIVEUP ", LOG)),
        "extract_done": len(re.findall(r"EXTRACT_DONE", LOG)),
        "days": sorted(set(re.findall(r"EXTRACT_DONE day=(\S+)", LOG))),
    }


def read_json(name):
    path = config.RESULTS / name
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def gold_info():
    conn = sqlite3.connect(config.DB_PATH)
    rows = conn.execute("SELECT COUNT(*), COUNT(DISTINCT sensor), COUNT(DISTINCT day), MIN(day), MAX(day), MAX(city) FROM gold_air_quality").fetchone()
    top = conn.execute(
        "SELECT sensor, day, hours_pm25_over_35, max_pm25 FROM gold_air_quality "
        "ORDER BY hours_pm25_over_35 DESC, max_pm25 DESC, sensor, day LIMIT 5"
    ).fetchall()
    peak = conn.execute("SELECT sensor, day, max_pm25 FROM gold_air_quality ORDER BY max_pm25 DESC, sensor, day LIMIT 1").fetchone()
    return rows, top, peak


def table(head, rows):
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for r in rows:
        lines.append("| " + " | ".join(str(v) for v in r) + " |")
    return "\n".join(lines)


def main():
    s = log_stats()
    (n_rows, n_sensors, n_days, d_min, d_max, city), top, peak = gold_info()
    api = read_json("api_explore.json")
    idem = read_json("idempotency.json")
    st = s["statuses"]
    n429, n503 = st.get("429", 0), st.get("503", 0)
    other = {k: v for k, v in st.items() if k not in ("200", "429", "503")}
    attempts = config.MAX_ATTEMPTS

    report = f"""# Hesabat — Hefte 4 (ID: {config.SID})

Menbe: `logs/pipeline.log` ({len(LOG.splitlines())} setir). Sehir: **{city}**, sensor sayi: **{n_sensors}**.

## 1. API-ni kesf
- Bir gunun datasi `per_page={api['per_page'] if api else config.PER_PAGE}` ile **{api['pages_with_data'] if api else '?'} sehifedir** ({api['rows'] if api else '?'} setir = {n_sensors} sensor x 24 saat). Sonuncu sehife per_page-den azdir, bu sebebden dayanma sherti `len(items) < per_page`-dir.
- Gorduyum status kodlari: {json.dumps(api['statuses']) if api else '?'} (404 yanlis ünvana sorgu ile).

## 2. Extract (log neticeleri)
Pipeline {s['extract_done']} gun-extract isletdi ({d_min if s['days'] else ''} — {d_max if s['days'] else ''}).

| Gostərici | Say |
|---|---:|
| Cemi sorgu | {s['requests']} |
| 200 | {st.get('200', 0)} |
| 429 | {n429} |
| 503 | {n503} |
| Diger xeta (timeout, baglanti) | {sum(other.values())} |
| Tekrar cehd (RETRY) | {s['retries']} |
| Imtina (GIVEUP) | {s['giveups']} |
| En uzun gozleme | {s['longest_wait']:.2f} s |
| Cemi gozleme | {s['total_wait']:.2f} s |

Retry: {attempts} cehdə qeder, eksponensial backoff (baza {config.BASE_DELAY} s, tavan {config.MAX_DELAY} s) + full jitter; 429-da `Retry-After` hormet olunur, ustune 0-1 s jitter.

## 3. Idempotent load
Gold cedveli `(sensor, day)` acari ile `INSERT ... ON CONFLICT DO UPDATE` edilir.
{f"{idem['day']} gunu 2 defe isledildi: setir sayi {idem['after_first']['count']} -> {idem['after_second']['count']}, cemlər {idem['after_first']['checksum']} -> {idem['after_second']['checksum']}. Neticə deyismedi: {idem['idempotent']}." if idem else 'idempotency_check.py hele isledilmeyib.'}
Gold cedvelinde cemi {n_rows} setir ({n_sensors} sensor x {n_days} gun).

## 4. PM2.5 > 35 hedini en cox asan sensor ve gun
{table(['sensor', 'day', 'hours_pm25_over_35', 'max_pm25'], top)}

En yuksek tek olcu: {peak[0]}, {peak[1]}, {peak[2]}. Beraberlik halinda siralama maks. PM2.5, sonra sensor ve gun uzre aparildi.

## 5. Airflow
DAG `week4_{config.SID}` (extract -> transform -> load, `retries=3`, `{{{{ ds }}}}` ile gun), 2026-11-01 — 2026-11-07 backfill. Screenshotlar: `screenshots/`.

## 6. Maraqli meslehetler
- `curl -i`: cavabin status kodu ve basliqlarini (`Retry-After`) gorub 429 cavabinin gozleme vaxti dediyini basa dusdum.
- Mock API kodunu oxumaq: serverin her sorguda `random.random()` ile xeta atdigini gorub neden neticelerin her isletmede ferqli oldugunu basa dusdum.
- `airflow dags test`: bir run-i UI olmadan terminalda icra edib sehvi tez tapdim.
"""
    (config.ROOT / "REPORT.md").write_text(report, encoding="utf-8")

    decisions = f"""# Qerar jurnali

## 1. Retry sayi ve gecikme
- Secim: en cox {attempts} cehd, gecikme `min({config.MAX_DELAY}, {config.BASE_DELAY} x 2^(cehd-1))` daxilinde tesadufi (full jitter); 429-da `Retry-After` + 0-1 s.
- Redd edilen: sabit gecikme (`sleep(2)`) ve sonsuz retry.
- Sebeb: API-nin xeta ehtimali ~{0.15 + (config.SID % 10) / 100:.2f} (429 ucun bunun 1/3-i). Bir sehife ucun {attempts} cehdin hamisinin ugursuz olma ehtimali ~{(0.15 + (config.SID % 10) / 100) ** attempts:.1e}. Menim logumda {s['requests']} sorgudan {n429 + n503} xeta oldu, en uzun gozleme {s['longest_wait']:.2f} s. Sabit gecikme butun clientleri eyni anda geri qaytarar, jitter bunun qarsisini alir.

## 2. Idempotentlik: upsert
- Secim: SQLite-da `(sensor, day)` PRIMARY KEY ve `INSERT ... ON CONFLICT DO UPDATE`.
- Redd edilen: yuklemeden evvel gunun setirlerini silib yeniden elave etmek (DELETE + INSERT), ve ya her defe cedveli tam yeniden yazmaq.
- Sebeb: upsert tek emeliyyatdir, yarimciq qalsa iki versiya yaranmir. Eyni gun 2 defe isledende setir sayi {idem['after_first']['count'] if idem else '?'} olaraq qaldi. Bronze ve silver ucun de eyni prinsip: gunun qovlugu her defe evvelce temizlenib yeniden yazilir.

## 3. Partisiyalama: gune gore qovluq
- Secim: `bronze/<tarix>/page_<n>.json`, `silver/day=<tarix>/readings.parquet`, `gold/day=<tarix>/gold.parquet`.
- Redd edilen: butun gunleri bir boyuk fayla yazmaq.
- Sebeb: DAG her run-da bir gunu isleyir ({{{{ ds }}}}), ona gore her gun ayri qovluqda saxlanir. Bir gunu yeniden islemek yalniz onun qovlugunu deyisir, qalan {n_days - 1} gune toxunmur.

## 4. SQLite (DuckDB yox)
- Secim: gold cedveli ucun SQLite (`timeout=30`).
- Redd edilen: DuckDB.
- Sebeb: Airflow backfill-de bir nece task prosesi eyni anda yazir. DuckDB faylini eyni anda bir proses yaza bilir, SQLite ise yazmalari novbeye qoyur. `ON CONFLICT` her ikisinde var.
"""
    (config.ROOT / "DECISIONS.md").write_text(decisions, encoding="utf-8")
    print("REPORT.md ve DECISIONS.md yaradildi")


if __name__ == "__main__":
    main()
