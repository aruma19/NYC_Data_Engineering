# Profil yellow 2022-01

Total baris: **200,000**

| Kolom | Tipe | Null | Null % | Min | Max | ~Distinct |
|---|---|---|---|---|---|---|
| vendor_id | string | 0 | 0.00% |  |  | 4 |
| pickup_datetime | timestamp | 0 | 0.00% | 2008-12-31 23:08:06 | 2022-01-31 23:59:52 | 174,874 |
| dropoff_datetime | timestamp | 0 | 0.00% | 2008-12-31 23:15:42 | 2022-02-01 15:54:12 | 184,165 |
| passenger_count | bigint | 5,618 | 2.81% | 0 | 9 | 9 |
| trip_distance | decimal(38,9) | 0 | 0.00% | 0E-9 | 96113.910000000 | 2,712 |
| rate_code | string | 5,618 | 2.81% |  |  | 7 |
| store_and_fwd_flag | string | 5,618 | 2.81% |  |  | 2 |
| payment_type | string | 0 | 0.00% |  |  | 5 |
| fare_amount | decimal(38,9) | 0 | 0.00% | -335.000000000 | 450.000000000 | 2,390 |
| extra | decimal(38,9) | 0 | 0.00% | -4.500000000 | 14.250000000 | 28 |
| mta_tax | decimal(38,9) | 0 | 0.00% | -0.500000000 | 0.500000000 | 4 |
| tip_amount | decimal(38,9) | 0 | 0.00% | -2.160000000 | 301.000000000 | 1,729 |
| tolls_amount | decimal(38,9) | 0 | 0.00% | -20.300000000 | 48.300000000 | 157 |
| imp_surcharge | decimal(38,9) | 0 | 0.00% | -0.300000000 | 0.300000000 | 3 |
| airport_fee | decimal(38,9) | 5,618 | 2.81% | -1.250000000 | 1.250000000 | 3 |
| total_amount | decimal(38,9) | 0 | 0.00% | -251.470000000 | 477.450000000 | 5,264 |
| pickup_location_id | string | 0 | 0.00% |  |  | 231 |
| dropoff_location_id | string | 0 | 0.00% |  |  | 252 |
| data_file_year | bigint | 0 | 0.00% | 2022 | 2022 | 1 |
| data_file_month | bigint | 0 | 0.00% | 1 | 1 | 1 |

## Nilai kolom kategori

| Kolom | Nilai (jumlah, %) |
|---|---|
| vendor_id | `2` (139,242, 69.6%), `1` (60,307, 30.2%), `6` (448, 0.2%), `5` (3, 0.0%) |
| rate_code | `1.0` (186,666, 93.3%), `None` (5,618, 2.8%), `2.0` (5,322, 2.7%), `5.0` (1,123, 0.6%), `99.0` (698, 0.3%), `3.0` (312, 0.2%), `4.0` (259, 0.1%), `6.0` (2, 0.0%) |
| store_and_fwd_flag | `N` (189,834, 94.9%), `None` (5,618, 2.8%), `Y` (4,548, 2.3%) |
| payment_type | `1` (152,393, 76.2%), `2` (40,205, 20.1%), `0` (5,618, 2.8%), `3` (939, 0.5%), `4` (845, 0.4%) |

## Sebaran per tanggal pickup

- Jumlah hari yang punya data: **31**
- Tanggal pertama / terakhir: 2022-01-01 / 2022-01-31
- Trip per hari: min 2,785, median 6,533, max 8,167

## Pelanggaran aturan bisnis

| Aturan | Jumlah baris | % |
|---|---|---|
| passenger_count_valid | 4,244 | 2.12% |
| trip_distance_valid | 2,372 | 1.19% |
| total_amount_positive | 1,057 | 0.53% |
| fare_amount_non_negative | 1,000 | 0.50% |
| speed_plausible | 371 | 0.19% |
| dropoff_after_pickup | 205 | 0.10% |
| pickup_in_load_month | 2 | 0.00% |
| trip_duration_max | 1 | 0.00% |

Baris yang melanggar minimal satu aturan: **7,788** (3.89%)

## Catatan analis

**Sumber & sampel.** BigQuery `tlc_yellow_trips_2022`, sampel 200.000 baris yang tersebar merata (hash), mencakup 31 hari. Sebaran metode bayar (kartu 76%, tunai 20%) sudah sesuai pola Yellow pada umumnya. Sebelumnya, waktu masih memakai "200.000 baris pertama", tunai hanya 6 trip dan zona teratas adalah bandara, jadi sampel lama tidak mewakili.

**Keputusan aturan.**
- `passenger_count`, `rate_code`, `store_and_fwd_flag` kosong bersamaan di 2,8% baris, selalu dengan `payment_type = 0` (Flex Fare / tidak tercatat). Tarif, jarak, dan lokasinya lengkap, jadi baris ini **tidak dikarantina**. Kolom kosong dipetakan ke "Unknown" di Gold.
- `passenger_count = 0` (2,1%) **dikarantina**: kalau kolomnya diisi, nilainya harus 1–9.
- `trip_distance = 0` atau > 500 mil (1,2%) **dikarantina**. Nilai maksimum 96.113 mil jelas rusak.
- `fare_amount` / `total_amount` negatif (sekitar 0,5%) **dikarantina**. Ini pola "mirrored negative fares" (koreksi/refund) yang disebut di repo acuan.
- `speed_plausible` (> 100 mph) dan `dropoff_after_pickup` dikarantina: waktunya tidak masuk akal.
- `pickup_in_load_month`: ada pickup tahun 2008/2009 (jam perangkat salah), jadi dikarantina.
- `vendor_id` 6 (0,2%, Myle Technologies) tetap diterima karena ada di `vendor_dim`. `vendor_id` 5 (3 baris) tidak ada di kamus data TLC; barisnya tetap diterima, tapi join ke `vendor_dim` tidak menemukan nama vendor. Kalau jumlahnya bertambah, perlu ditanyakan ke pemilik data.

**Hasil:** 3,9% baris masuk quarantine (sebelumnya 23%, karena baris kosong ikut dibuang).
