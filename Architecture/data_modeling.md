# Data Modeling: Gold Layer (Star Schema)

## Proses desain (metode Kimball)

1. **Pilih proses bisnis**: perjalanan (trip), pendapatan, pembayaran driver, dan keseimbangan supply-demand per zona.
2. **Tentukan grain**: arti satu baris di tabel fakta. Grain ditentukan sebelum kolom apa pun.
3. **Identifikasi dimensi**: konteks untuk filter dan group by (kapan, di mana, siapa, bagaimana).
4. **Identifikasi fakta**: angka yang dijumlah atau dirata-rata.

## Bus matrix

| Fact \ Dimensi | date | time | zone | service_type | vendor | payment_type | rate_code | trip_type | platform | hvfhv_base |
|---|---|---|---|---|---|---|---|---|---|---|
| trip_fact | ✔ | ✔ | ✔ (PU & DO) | ✔ | ✔ | ✔ | ✔ | ✔ | ✔ | ✔ |
| revenue_fact | ✔ | ✔ | ✔ (PU & DO) | ✔ | | ✔ | | | ✔ | |
| hvfhv_driver_payout_fact | ✔ | ✔ | ✔ (PU & DO) | | | | | | ✔ | ✔ |
| zone_supply_demand_fact | ✔ | (jam) | ✔ | ✔ | | | | | | |

## Tabel fakta

| Fact | Grain | Sumber | Partisi | Dashboard |
|---|---|---|---|---|
| `trip_fact` | 1 baris = 1 trip | yellow, green, fhv, hvfhv | service_type, load_month | #1 Trip Analysis |
| `revenue_fact` | 1 baris = 1 trip berbayar | yellow, green, hvfhv (FHV tidak punya data tarif) | service_type, load_month | #2 Revenue |
| `hvfhv_driver_payout_fact` | 1 baris = 1 trip HV-FHV | hvfhv | load_month | #3 Driver Payout Fairness |
| `zone_supply_demand_fact` | zona × service × tanggal × jam | semua | service_type, load_month | #4 Fleet Idle / Supply-Demand |

### trip_fact
- **Key**: `trip_id`, `service_type_key`, `vendor_key`, `platform_key`, `dispatching_base_num`, `pickup_date_key`, `pickup_time_key`, `dropoff_date_key`, `dropoff_time_key`, `pu_zone_key`, `do_zone_key`, `rate_code_key`, `payment_type_key`, `trip_type_key`.
- **Measure**: `passenger_count`, `trip_distance_miles`, `trip_duration_min`, `avg_speed_mph`.
- **Atribut**: `pickup_datetime`, `dropoff_datetime`, `is_shared_ride`.

### revenue_fact
- **Measure**: `fare_amount`, `taxes_and_fees`, `tip_amount`, `tolls_amount`, `congestion_surcharge`, `airport_fee`, `total_amount`, `trip_distance_miles`.
- **Flag**: `is_airport_trip`, bernilai true kalau `airport_fee > 0` atau zona pickup/dropoff adalah EWR (1), JFK (132), atau LGA (138).

Komponen biaya taxi dan HV-FHV diseragamkan:

| Kolom fact | Taxi (yellow/green) | HV-FHV |
|---|---|---|
| fare_amount | fare_amount | base_passenger_fare |
| taxes_and_fees | extra + mta_tax + improvement_surcharge (+ ehail_fee) | bcf + sales_tax |
| tip_amount | tip_amount | tips |
| total_amount | total_amount (dari sumber) | dihitung dari semua komponen |

### hvfhv_driver_payout_fact
- **Measure**: `wait_time_sec` (request sampai pickup), `trip_miles`, `trip_time_sec`, `base_passenger_fare`, `tips`, `rider_total_paid`, `driver_pay`.
- **Rasio**: `driver_pay_to_fare_ratio`, `driver_pay_per_mile`, `driver_pay_per_hour`.
- **Flag**: `is_shared_ride`, `is_wav_request`, `originating_base_imputed`.

### zone_supply_demand_fact
- **Measure**: `pickup_count` (demand), `dropoff_count` (supply: mobil yang baru kosong), `net_supply = dropoff - pickup`.
- **Catatan**: data TLC tidak punya ID driver, jadi "waktu idle" tidak bisa diukur langsung. `net_supply` dipakai sebagai proxy. Asumsinya, mobil yang drop-off di zona X pada jam H siap melayani pickup berikutnya di zona yang sama.

## Dimensi

| Dim | Key | Atribut | Asal |
|---|---|---|---|
| date_dim | date_key (yyyyMMdd) | full_date, year, quarter, month, month_name, year_month, day_of_month, day_of_week, day_name, week_of_year, is_weekend | generated 2009–2030 |
| time_dim | time_key (HHmm) | time_label, hour, minute, period_of_day, is_rush_hour | generated, 1440 baris |
| zone_dim | zone_key (LocationID) | zone_name, borough, is_airport | BigQuery `taxi_zone_geom` (fallback CSV TLC) |
| service_type_dim | service_type_key | service_type_code, service_type_desc | config |
| vendor_dim | vendor_key | vendor_name | data dictionary TLC |
| payment_type_dim | payment_type_key | payment_type_desc | data dictionary TLC |
| rate_code_dim | rate_code_key | rate_code_desc | data dictionary TLC |
| trip_type_dim | trip_type_key | trip_type_desc | data dictionary TLC |
| platform_dim | platform_key | hvfhs_license_num, platform_name | HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft, 0 = bukan HV-FHV |
| hvfhv_base_dim | base_num | hvfhs_license_num, platform_name | tumbuh dari data HV-FHV setiap bulan |

## Keputusan pemodelan

1. **Key deterministik, bukan surrogate sequence.** `date_key = 20220115` dan `zone_key = LocationID`. Fact bisa dibangun tanpa lookup ke dim, idempotent, dan sumber bisa diproses paralel. Trade-off: perubahan atribut dim tidak dilacak historinya (SCD tipe 1). Untuk data referensi TLC yang hampir tidak berubah, ini cukup.
2. **Baris "Unknown" (-1) di setiap dim.** Fact dengan nilai NULL (misalnya FHV tanpa lokasi) tetap bisa di-join, jadi tidak hilang diam-diam dari dashboard.
3. **Satu `trip_fact` untuk semua sumber** (conformed). Kolom yang tidak ada di sumber tertentu diisi -1 atau NULL. Dashboard bisa membandingkan antar layanan dengan satu query.
4. **Fact terpisah untuk payout driver**: kolom pembayaran driver hanya ada di HV-FHV, dan menaruhnya di `trip_fact` akan membuat 3 dari 4 sumber penuh NULL.
5. **Partisi `service_type`/`load_month`** mengikuti unit kerja pipeline: setiap DAG run menulis tepat satu partisi, dan query dashboard per bulan cukup membaca partisi itu (partition pruning).
