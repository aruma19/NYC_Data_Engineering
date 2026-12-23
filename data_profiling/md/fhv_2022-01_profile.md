# Profil fhv 2022-01

Total baris: **200,000**

| Kolom | Tipe | Null | Null % | Min | Max | ~Distinct |
|---|---|---|---|---|---|---|
| dispatching_base_num | string | 0 | 0.00% |  |  | 459 |
| pickup_datetime | timestamp_ntz | 0 | 0.00% |  |  | 179,060 |
| dropOff_datetime | timestamp_ntz | 0 | 0.00% |  |  | 178,663 |
| PUlocationID | double | 153,090 | 76.55% | 1.0 | 265.0 | 249 |
| DOlocationID | double | 22,997 | 11.50% | 1.0 | 265.0 | 247 |
| SR_Flag | int | 200,000 | 100.00% | None | None | 0 |
| Affiliated_base_number | string | 0 | 0.00% |  |  | 649 |

## Sebaran per tanggal pickup

- Jumlah hari yang punya data: **31**
- Tanggal pertama / terakhir: 2022-01-01 / 2022-01-31
- Trip per hari: min 1,818, median 7,080, max 8,148

## Pelanggaran aturan bisnis

| Aturan | Jumlah baris | % |
|---|---|---|
| trip_duration_max | 28 | 0.01% |
| duplicate_record | 10 | 0.01% |

Baris yang melanggar minimal satu aturan: **38** (0.02%)

## Catatan analis

**Sumber & sampel.** File TLC `fhv_tripdata_2022-01.parquet` (BigQuery hanya punya FHV sampai 2017). Sampel sistematis 200.000 baris (setiap n baris) dari file yang terurut waktu, mencakup 31 hari. Sebelumnya, "200.000 baris pertama" hanya berisi 1–6 Januari.

**Keputusan aturan.**
- `PUlocationID` kosong di **76,6%** baris dan `DOlocationID` kosong di 11,5%. Untuk FHV ini normal (base tradisional sering tidak melaporkan lokasi), jadi lokasi **boleh kosong**. Lokasi kosong dipetakan ke zona "Unknown". Konsekuensinya: dashboard zona memakai filter `zone_name <> 'Unknown'`, dan FHV kurang terwakili di analisis per zona.
- FHV **tidak punya tarif, tip, atau metode bayar**, jadi tidak masuk `revenue_fact`. FHV hanya menjawab pertanyaan "di mana dan kapan".
- `trip_duration_max` (> 24 jam, 28 baris) dan `duplicate_record` (10 baris) **dikarantina**.
- `SR_Flag` 100% kosong (tidak ada shared ride), jadi diabaikan.

**Hasil:** 0,02% quarantine. FHV paling "bersih" karena kolomnya paling sedikit.
