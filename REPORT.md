# Hesabat — Hefte 4 (ID: 2026201201)

Menbe: `logs/pipeline.log` (46 setir). Sehir: **Lənkəran**, sensor sayi: **4**.

## 1. API-ni kesf
- Bir gunun datasi `per_page=20` ile **5 sehifedir** (96 setir = 4 sensor x 24 saat). Sonuncu sehife per_page-den azdir, bu sebebden dayanma sherti `len(items) < per_page`-dir.
- Gorduyum status kodlari: {"200": 5, "404": 1} (404 yanlis ünvana sorgu ile).

## 2. Extract (log neticeleri)
Pipeline 3 gun-extract isletdi (2026-11-03 — 2026-11-03).

| Gostərici | Say |
|---|---:|
| Cemi sorgu | 15 |
| 200 | 15 |
| 429 | 0 |
| 503 | 0 |
| Diger xeta (timeout, baglanti) | 0 |
| Tekrar cehd (RETRY) | 0 |
| Imtina (GIVEUP) | 0 |
| En uzun gozleme | 0.00 s |
| Cemi gozleme | 0.00 s |

Retry: 6 cehdə qeder, eksponensial backoff (baza 0.5 s, tavan 8.0 s) + full jitter; 429-da `Retry-After` hormet olunur, ustune 0-1 s jitter.

## 3. Idempotent load
Gold cedveli `(sensor, day)` acari ile `INSERT ... ON CONFLICT DO UPDATE` edilir.
2026-11-03 gunu 2 defe isledildi: setir sayi 4 -> 4, cemlər [45.35, 215.7, 22] -> [45.35, 215.7, 22]. Neticə deyismedi: True.
Gold cedvelinde cemi 4 setir (4 sensor x 1 gun).

## 4. PM2.5 > 35 hedini en cox asan sensor ve gun
| sensor | day | hours_pm25_over_35 | max_pm25 |
|---|---|---|---|
| S17-2 | 2026-11-03 | 8 | 63.3 |
| S17-3 | 2026-11-03 | 6 | 54.8 |
| S17-4 | 2026-11-03 | 4 | 50.1 |
| S17-1 | 2026-11-03 | 4 | 47.5 |

En yuksek tek olcu: S17-2, 2026-11-03, 63.3. Beraberlik halinda siralama maks. PM2.5, sonra sensor ve gun uzre aparildi.

## 5. Airflow
DAG `week4_2026201201` (extract -> transform -> load, `retries=3`, `{{ ds }}` ile gun), 2026-11-01 — 2026-11-07 backfill. Screenshotlar: `screenshots/`.

## 6. Maraqli meslehetler
- `curl -i`: cavabin status kodu ve basliqlarini (`Retry-After`) gorub 429 cavabinin gozleme vaxti dediyini basa dusdum.
- Mock API kodunu oxumaq: serverin her sorguda `random.random()` ile xeta atdigini gorub neden neticelerin her isletmede ferqli oldugunu basa dusdum.
- `airflow dags test`: bir run-i UI olmadan terminalda icra edib sehvi tez tapdim.
