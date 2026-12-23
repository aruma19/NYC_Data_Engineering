# Profil hvfhv 2022-01

Total baris: **200,000**

| Kolom | Tipe | Null | Null % | Min | Max | ~Distinct |
|---|---|---|---|---|---|---|
| hvfhs_license_num | string | 0 | 0.00% |  |  | 2 |
| dispatching_base_num | string | 0 | 0.00% |  |  | 25 |
| originating_base_num | string | 53,033 | 26.52% |  |  | 25 |
| request_datetime | timestamp_ntz | 0 | 0.00% |  |  | 204,970 |
| on_scene_datetime | timestamp_ntz | 53,031 | 26.52% |  |  | 142,706 |
| pickup_datetime | timestamp_ntz | 0 | 0.00% |  |  | 181,936 |
| dropoff_datetime | timestamp_ntz | 0 | 0.00% |  |  | 190,607 |
| PULocationID | bigint | 0 | 0.00% | 3 | 265 | 259 |
| DOLocationID | bigint | 0 | 0.00% | 1 | 265 | 260 |
| trip_miles | double | 0 | 0.00% | 0.0 | 180.133 | 14,909 |
| trip_time | bigint | 0 | 0.00% | 1 | 31970 | 4,169 |
| base_passenger_fare | double | 0 | 0.00% | -64.03 | 518.87 | 7,908 |
| tolls | double | 0 | 0.00% | 0.0 | 59.55 | 1,234 |
| bcf | double | 0 | 0.00% | 0.0 | 15.57 | 608 |
| sales_tax | double | 0 | 0.00% | 0.0 | 46.05 | 1,124 |
| congestion_surcharge | double | 0 | 0.00% | 0.0 | 5.5 | 3 |
| airport_fee | double | 0 | 0.00% | 0.0 | 5.0 | 4 |
| tips | double | 0 | 0.00% | 0.0 | 203.16 | 1,770 |
| driver_pay | double | 0 | 0.00% | 0.0 | 369.6 | 6,735 |
| shared_request_flag | string | 0 | 0.00% |  |  | 1 |
| shared_match_flag | string | 0 | 0.00% |  |  | 2 |
| access_a_ride_flag | string | 0 | 0.00% |  |  | 2 |
| wav_request_flag | string | 0 | 0.00% |  |  | 2 |
| wav_match_flag | string | 0 | 0.00% |  |  | 2 |

## Nilai kolom kategori

| Kolom | Nilai (jumlah, %) |
|---|---|
| hvfhs_license_num | `HV0003` (146,919, 73.5%), `HV0005` (53,081, 26.5%) |
| shared_request_flag | `N` (200,000, 100.0%) |
| shared_match_flag | `N` (199,987, 100.0%), `Y` (13, 0.0%) |
| access_a_ride_flag | ` ` (146,919, 73.5%), `N` (53,081, 26.5%) |
| wav_request_flag | `N` (199,807, 99.9%), `Y` (193, 0.1%) |
| wav_match_flag | `N` (189,501, 94.8%), `Y` (10,499, 5.2%) |

## Sebaran per tanggal pickup

- Jumlah hari yang punya data: **31**
- Tanggal pertama / terakhir: 2022-01-01 / 2022-01-31
- Trip per hari: min 4,560, median 6,136, max 8,557

## Pelanggaran aturan bisnis

| Aturan | Jumlah baris | % |
|---|---|---|
| request_before_pickup | 2,390 | 1.20% |
| base_passenger_fare_non_negative | 268 | 0.13% |
| trip_miles_valid | 44 | 0.02% |

Baris yang melanggar minimal satu aturan: **2,685** (1.34%)

## Catatan analis

**Sumber & sampel.** File TLC `fhvhv_tripdata_2022-01.parquet` (sekitar 14,8 juta baris; tidak ada di BigQuery). Sampel sistematis 200.000 baris, mencakup 31 hari. Sebelumnya, "200.000 baris pertama" hanya berisi tanggal 1 Januari. Proporsi Uber (HV0003) 73,5% vs Lyft (HV0005) 26,5% sesuai pangsa pasar yang dilaporkan TLC.

**Keputusan aturan.**
- `request_before_pickup` (1,2%): waktu request **setelah** pickup tidak mungkin terjadi, jadi **dikarantina**.
- `base_passenger_fare` negatif (0,13%) **dikarantina** (refund/koreksi).
- `trip_miles = 0` (0,02%) **dikarantina**.
- `originating_base_num` dan `on_scene_datetime` kosong di 26,5% baris, persis jumlah trip Lyft. Lyft memang tidak melaporkan kedua kolom ini, jadi **boleh kosong**. Akibatnya, waktu tunggu (`wait_time_sec`) dihitung dari request ke pickup, bukan ke on-scene.
- `access_a_ride_flag` berisi spasi `' '` untuk semua trip Uber. Ini kode kosong dari Uber, bukan error.
- Tidak ada metode bayar (selalu lewat aplikasi), jadi `payment_type` di Gold = "Unknown / not applicable".

**Hasil:** 1,3% quarantine.
