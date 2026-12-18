# Qerar jurnali

## 1. Retry sayi ve gecikme
- Secim: en cox 6 cehd, gecikme `min(8.0, 0.5 x 2^(cehd-1))` daxilinde tesadufi (full jitter); 429-da `Retry-After` + 0-1 s.
- Redd edilen: sabit gecikme (`sleep(2)`) ve sonsuz retry.
- Sebeb: API-nin xeta ehtimali ~0.16 (429 ucun bunun 1/3-i). Bir sehife ucun 6 cehdin hamisinin ugursuz olma ehtimali ~1.7e-05. Menim logumda 15 sorgudan 0 xeta oldu, en uzun gozleme 0.00 s. Sabit gecikme butun clientleri eyni anda geri qaytarar, jitter bunun qarsisini alir.

## 2. Idempotentlik: upsert
- Secim: SQLite-da `(sensor, day)` PRIMARY KEY ve `INSERT ... ON CONFLICT DO UPDATE`.
- Redd edilen: yuklemeden evvel gunun setirlerini silib yeniden elave etmek (DELETE + INSERT), ve ya her defe cedveli tam yeniden yazmaq.
- Sebeb: upsert tek emeliyyatdir, yarimciq qalsa iki versiya yaranmir. Eyni gun 2 defe isledende setir sayi 4 olaraq qaldi. Bronze ve silver ucun de eyni prinsip: gunun qovlugu her defe evvelce temizlenib yeniden yazilir.

## 3. Partisiyalama: gune gore qovluq
- Secim: `bronze/<tarix>/page_<n>.json`, `silver/day=<tarix>/readings.parquet`, `gold/day=<tarix>/gold.parquet`.
- Redd edilen: butun gunleri bir boyuk fayla yazmaq.
- Sebeb: DAG her run-da bir gunu isleyir ({{ ds }}), ona gore her gun ayri qovluqda saxlanir. Bir gunu yeniden islemek yalniz onun qovlugunu deyisir, qalan 0 gune toxunmur.

## 4. SQLite (DuckDB yox)
- Secim: gold cedveli ucun SQLite (`timeout=30`).
- Redd edilen: DuckDB.
- Sebeb: Airflow backfill-de bir nece task prosesi eyni anda yazir. DuckDB faylini eyni anda bir proses yaza bilir, SQLite ise yazmalari novbeye qoyur. `ON CONFLICT` her ikisinde var.
