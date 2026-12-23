# Profil green 2022-01

Total baris: **62,495**

| Kolom | Tipe | Null | Null % | Min | Max | ~Distinct |
|---|---|---|---|---|---|---|
| vendor_id | string | 0 | 0.00% |  |  | 2 |
| pickup_datetime | timestamp | 0 | 0.00% | 2009-01-01 00:34:01 | 2022-01-31 23:57:37 | 60,249 |
| dropoff_datetime | timestamp | 0 | 0.00% | 2009-01-01 17:05:20 | 2022-02-01 21:01:54 | 61,923 |
| store_and_fwd_flag | string | 6,295 | 10.07% |  |  | 2 |
| rate_code | string | 6,295 | 10.07% |  |  | 5 |
| passenger_count | bigint | 6,295 | 10.07% | 0 | 8 | 9 |
| trip_distance | decimal(38,9) | 0 | 0.00% | 0E-9 | 224481.380000000 | 1,962 |
| fare_amount | decimal(38,9) | 0 | 0.00% | -65.000000000 | 604.500000000 | 2,621 |
| extra | decimal(38,9) | 0 | 0.00% | -4.500000000 | 4.500000000 | 10 |
| mta_tax | decimal(38,9) | 0 | 0.00% | -0.500000000 | 0.500000000 | 3 |
| tip_amount | decimal(38,9) | 0 | 0.00% | -0.860000000 | 76.770000000 | 1,341 |
| tolls_amount | decimal(38,9) | 0 | 0.00% | -6.550000000 | 44.750000000 | 30 |
| ehail_fee | decimal(38,9) | 62,495 | 100.00% | None | None | 0 |
| airport_fee | decimal(38,9) | 62,495 | 100.00% | None | None | 0 |
| total_amount | decimal(38,9) | 0 | 0.00% | -71.850000000 | 605.300000000 | 4,245 |
| payment_type | string | 6,295 | 10.07% |  |  | 5 |
| distance_between_service | decimal(38,9) | 62,495 | 100.00% | None | None | 0 |
| time_between_service | bigint | 62,495 | 100.00% | None | None | 0 |
| trip_type | string | 6,295 | 10.07% |  |  | 2 |
| imp_surcharge | decimal(38,9) | 0 | 0.00% | -0.300000000 | 0.300000000 | 3 |
| pickup_location_id | string | 0 | 0.00% |  |  | 230 |
| dropoff_location_id | string | 0 | 0.00% |  |  | 237 |
| data_file_year | bigint | 0 | 0.00% | 2022 | 2022 | 1 |
| data_file_month | bigint | 0 | 0.00% | 1 | 1 | 1 |

## Nilai kolom kategori

| Kolom | Nilai (jumlah, %) |
|---|---|
| vendor_id | `2` (53,090, 85.0%), `1` (9,405, 15.0%) |
| store_and_fwd_flag | `N` (55,591, 89.0%), `None` (6,295, 10.1%), `Y` (609, 1.0%) |
| rate_code | `1.0` (53,287, 85.3%), `None` (6,295, 10.1%), `5.0` (2,704, 4.3%), `2.0` (119, 0.2%), `4.0` (53, 0.1%), `3.0` (37, 0.1%) |
| payment_type | `1.0` (34,108, 54.6%), `2.0` (21,638, 34.6%), `None` (6,295, 10.1%), `3.0` (319, 0.5%), `4.0` (134, 0.2%), `5.0` (1, 0.0%) |
| trip_type | `1.0` (53,900, 86.2%), `None` (6,295, 10.1%), `2.0` (2,300, 3.7%) |

## Sebaran per tanggal pickup

- Jumlah hari yang punya data: **31**
- Tanggal pertama / terakhir: 2022-01-01 / 2022-01-31
- Trip per hari: min 384, median 2,191, max 2,568

## Pelanggaran aturan bisnis

| Aturan | Jumlah baris | % |
|---|---|---|
| trip_distance_valid | 3,655 | 5.85% |
| total_amount_positive | 304 | 0.49% |
| speed_plausible | 289 | 0.46% |
| passenger_count_valid | 214 | 0.34% |
| fare_amount_non_negative | 209 | 0.33% |
| dropoff_after_pickup | 84 | 0.13% |
| pickup_in_load_month | 4 | 0.01% |

Baris yang melanggar minimal satu aturan: **4,118** (6.59%)

## Catatan analis

**Sumber & sampel.** BigQuery `tlc_green_trips_2022`. Total bulan ini hanya 62.495 baris (di bawah `MAX_ROWS`), jadi seluruh bulan diambil, mencakup 31 hari.

**Keputusan aturan.**
- 10,1% baris mengosongkan `payment_type`, `rate_code`, `passenger_count`, `trip_type`, dan `store_and_fwd_flag` bersamaan, tapi tarif, jarak, dan lokasinya lengkap. Polanya sama dengan Yellow, jadi baris ini **tidak dikarantina**; kolom kosong menjadi "Unknown" di Gold. Sebelum aturan ini diubah, rejection rate Green 16,2%, dan sekarang 6,6%.
- `trip_distance = 0` (5,9%) **dikarantina**. Persentasenya lebih tinggi dari Yellow, kemungkinan karena perjalanan yang dibatalkan atau tarif flat (rate code 5 = negotiated fare, 4,3%).
- Tarif atau total negatif (sekitar 0,5%) **dikarantina**.
- `passenger_count = 0` (0,3%) **dikarantina**.
- `ehail_fee`, `airport_fee`, `distance_between_service`, `time_between_service` 100% kosong. Kolom ini memang tidak dipakai Green 2022 dan tidak masuk Gold.
- Green tidak punya airport fee, jadi flag bandara di Gold untuk Green diturunkan dari zona (bukan dari fee).
