# Panduan Memahami Project NYC Taxi Data Platform

Panduan ini untuk kamu yang belum pernah membuat pipeline data. Baca berurutan. Setiap bagian menjawab tiga hal: **apa**, **kenapa perlu**, dan **di mana kodenya**.

---

## 1. Gambaran besar dalam satu paragraf

Kota New York mencatat setiap perjalanan taksi dan ojek online (Uber/Lyft): jam naik dan turun, lokasi, jarak, tarif, tip, dan bayaran driver. Datanya **jutaan baris per bulan** dan **kotor**: ada perjalanan dengan jarak 0, tarif minus, jam turun lebih awal dari jam naik, dan baris dobel. Tugas seorang **data engineer** adalah membangun "pabrik" otomatis yang setiap bulan:
1. mengambil data baru,
2. memeriksa dan membersihkannya,
3. menyusunnya supaya mudah dianalisis,
4. menyajikannya ke dashboard,

dan memberi tahu kita kalau ada yang rusak. Pabrik itulah yang disebut **data pipeline**.

---

## 2. Perjalanan SATU baris data dari awal sampai dashboard

Bayangkan satu baris perjalanan Yellow Taxi bulan Januari 2022:

```
vendor_id="1", pickup="2022-01-10 08:30", dropoff="2022-01-10 08:50",
pickup_location_id="132" (JFK), dropoff_location_id="236", trip_distance=3.2,
fare_amount=12.5, total_amount=15.8, ...
```

| Langkah | Apa yang terjadi pada baris ini | File |
|---|---|---|
| **0. Airflow memulai run** | `start_run` mencatat run baru di control table dan memutuskan "bulan ini kita proses 2022-01". | `src/audit/control_table.py` |
| **1. Extract → STG** | Query ke BigQuery `SELECT ... WHERE data_file_month = 1`. Hasilnya disimpan sebagai file Parquet di HDFS: `/nyc/stg/yellow/yellow_tripdata_2022-01.parquet` | `src/ingestion/bigquery_extractor.py`, `extract_to_stg.py` |
| **2. Bronze** | File disalin ke `/nyc/bronze/yellow/load_month=2022-01/`. Ini arsip mentah yang tidak boleh diubah. | `src/ingestion/load_bronze.py` |
| **3. Schema gate** | Cek: apakah kolom dan tipenya masih sama dengan yang disepakati (kontrak)? Kalau BigQuery tiba-tiba mengganti nama kolom, pipeline berhenti di sini. | `src/schema_contract/schema_check.py` |
| **4. Silver** | Nama kolom diseragamkan (`pickup_location_id` jadi `pu_location_id`, string `"132"` jadi angka `132`). Lalu baris diperiksa terhadap ±12 aturan bisnis. Baris ini lolos semua, jadi masuk **cleansed**. Kalau gagal, misalnya jarak 0, baris masuk **error/quarantine** dengan catatan `failed_rules="trip_distance_valid"`. | `src/transformation/` |
| **5. GX gate** | Great Expectations memeriksa ulang SELURUH data cleansed: apakah `trip_id` unik, tidak ada dropoff < pickup, dan seterusnya. Ini menangkap bug di kode kita sendiri. | `src/quality_gate/` |
| **6. Gold** | Baris diubah ke bentuk star schema: `pickup_date_key=20220110`, `pickup_time_key=830`, `pu_zone_key=132`, `trip_duration_min=20`, `is_airport_trip=true`. Hasilnya masuk ke `trip_fact`, `revenue_fact`, dan `zone_supply_demand_fact`. | `src/loading/facts/` |
| **7. Hive** | Partisi baru (`service_type=yellow/load_month=2022-01`) didaftarkan ke Hive Metastore supaya bisa di-query dengan SQL. | `src/loading/hive_register.py` |
| **8. Selesai** | `mark_success` mengecek: jumlah baris Bronze = cleansed + error? Kalau ya, status `success`. | `src/audit/control_table.py` |
| **9. Dashboard** | Superset menjalankan `SELECT ... FROM nyc_gold.trip_fact JOIN zone_dim ...` dan menampilkan bahwa JFK ramai jam 08:00. | `superset/dashboard_queries.sql` |

Kalau langkah mana pun gagal, task `mark_failed` menandai run sebagai `failed`, dan email alert terkirim (lihat di MailHog http://localhost:8025).

---

## 3. Konsep-konsep penting

### 3.1 Data lake dan HDFS
**HDFS** (Hadoop Distributed File System) adalah "hard disk raksasa" yang tersebar di banyak komputer. File besar dipecah jadi blok dan disimpan di beberapa mesin (*datanode*). Satu mesin pusat (*namenode*) mencatat letak setiap blok. Di project ini, satu namenode dan satu datanode jalan di Docker.

**Parquet** adalah format file kolumnar. Data disimpan per kolom, bukan per baris. Akibatnya:
- query yang hanya butuh 3 dari 20 kolom cukup membaca 3 kolom itu (cepat);
- kompresinya bagus;
- schema-nya tersimpan di dalam file.

### 3.2 Medallion architecture (STG → Bronze → Silver → Gold)
Analogi dapur restoran:
- **STG/Bronze** = bahan mentah dari pasar, disimpan apa adanya. Kalau resep salah, bahan masih ada untuk dimasak ulang.
- **Silver** = bahan yang sudah dicuci dan dipotong. Bahan busuk dipisah ke kotak "quarantine", tidak langsung dibuang, supaya bisa dicek kenapa busuk.
- **Gold** = makanan siap saji, ditata sesuai pesanan (dashboard).

### 3.3 Partisi
Data disimpan dalam folder per bulan: `load_month=2022-01/`, `load_month=2022-02/`. Manfaatnya:
- query "bulan Januari saja" cukup membuka satu folder (*partition pruning*);
- memproses ulang Januari cukup menimpa folder Januari, bulan lain tidak tersentuh.

### 3.4 Apache Spark
Mesin untuk mengolah data besar secara paralel. Kodenya mirip pandas, tapi **lazy**: perintah seperti `filter` dan `select` hanya menyusun rencana, dan baru dieksekusi saat ada *action* seperti `count()` atau `write`. Di project ini Spark jalan dalam mode `local[*]`, artinya memakai semua core CPU satu mesin.

Contoh dari `src/transformation/rules.py`:
```python
("trip_distance_valid", (F.col("trip_distance") > 0) & (F.col("trip_distance") <= 500))
```
Artinya: baris lolos aturan ini kalau jaraknya di atas 0 dan maksimal 500 mil.

### 3.5 Schema contract
"Kontrak" berupa file JSON berisi daftar kolom dan tipe yang disepakati dengan pemilik data. Setiap data baru datang, schema-nya dicocokkan dengan kontrak. Kenapa perlu? Tanpa kontrak, kolom yang diganti nama di sumber bisa membuat seluruh kolom tarif jadi NULL tanpa ada error sama sekali. Ini yang disebut **silent failure**, jenis kegagalan paling berbahaya.

### 3.6 Quarantine
Baris jelek **tidak dibuang**. Baris itu disimpan terpisah, lengkap dengan alasan penolakannya. Manfaatnya:
- bisa dilaporkan ke tim bisnis ("3% data bulan ini punya passenger_count kosong");
- kalau aturan kita ternyata terlalu ketat, data masih bisa diselamatkan;
- jumlah baris bisa direkonsiliasi: `source = cleansed + error`. Tidak ada baris yang hilang misterius.

### 3.7 Great Expectations (GX)
Library untuk menulis "harapan" terhadap data, misalnya `ExpectColumnValuesToBeUnique("trip_id")`. Bedanya dengan aturan Silver:
- aturan Silver **menyaring** data;
- GX **menguji hasil** saringan. Kalau GX gagal, berarti ada bug di kode atau sesuatu yang aneh, dan data tidak boleh lanjut ke dashboard.

### 3.8 Star schema (data modeling)
Cara menata tabel supaya mudah dianalisis:
- **Fact table** berisi kejadian dan angkanya (1 baris = 1 trip: jarak, tarif, durasi), plus *key* ke dimensi.
- **Dimension table** berisi konteks untuk filter dan group by: tanggal (hari apa, weekend?), zona (nama, borough), metode bayar.

Contoh query: "total pendapatan per borough di hari Sabtu" = fact JOIN zone_dim JOIN date_dim, lalu GROUP BY. Detail lengkapnya ada di `Architecture/data_modeling.md`.

**Grain** = definisi satu baris fact. Selalu tentukan grain duluan. Contoh: `zone_supply_demand_fact` punya grain "1 zona × 1 layanan × 1 tanggal × 1 jam".

### 3.9 Hive Metastore
File Parquet di HDFS tidak bisa langsung di-query pakai SQL. Hive Metastore adalah "katalog" yang mencatat: tabel `trip_fact` punya kolom apa, filenya di folder mana, dan partisinya apa saja. Superset bertanya ke HiveServer2, lalu HiveServer2 melihat katalog dan membaca file Parquet. Partisi baru harus **didaftarkan**; kalau tidak, datanya ada di HDFS tapi tidak terlihat di SQL.

### 3.10 Airflow (orkestrasi)
Airflow menjalankan step-step pipeline sesuai urutan dan jadwal. Satu alur kerja disebut **DAG** (Directed Acyclic Graph). Setiap kotak di DAG adalah **task**. Fitur yang dipakai:
- **retries**: extract boleh dicoba ulang 2 kali karena jaringan bisa putus. Gate tidak di-retry karena hasilnya akan sama.
- **trigger_rule="one_failed"**: task `mark_failed` hanya jalan kalau ada task yang gagal.
- **on_failure_callback**: memanggil fungsi pengirim email saat task gagal.
- **XCom**: cara task berbagi nilai kecil. `start_run` mengembalikan "2022-01", lalu task lain membacanya lewat `{{ ti.xcom_pull(task_ids='start_run') }}`.
- **max_active_runs=1**: satu DAG tidak boleh menjalankan dua bulan bersamaan.

### 3.11 Control table
Tabel di PostgreSQL yang mencatat setiap run: kapan mulai, step terakhir, jumlah baris, status. Ibaratnya buku log satpam. Dari tabel ini kita bisa menjawab "bulan apa yang sudah sukses?", "kenapa volume bulan ini turun 60%?", dan "berapa persen data ditolak?".

### 3.12 Idempotency
**Menjalankan pipeline yang sama 1 kali atau 100 kali hasilnya harus identik**: tidak ada data dobel, dan tidak ada file setengah jadi. Kenapa penting? Di dunia nyata pipeline sering diulang (gagal di tengah, data sumber dikoreksi, bug diperbaiki). Teknik yang dipakai:
1. **Overwrite per partisi**, bukan append. Run ulang Januari menimpa folder Januari.
2. **Tulis ke tmp, lalu rename.** Rename di HDFS bersifat atomic: terjadi utuh atau tidak sama sekali.
3. **Key deterministik.** `trip_id` = hash dari isi baris, jadi run ulang menghasilkan id yang sama.
4. **`IF NOT EXISTS` dan `ON CONFLICT DO UPDATE`** di SQL.

Tabel lengkapnya ada di ADR-06 dalam `Architecture/architecture_decisions.md`.

---

## 4. Urutan belajar yang disarankan

1. **Baca config dulu**: `config/pipeline_config.yaml`. Di sini kamu melihat sumber, kolom, dan aturan.
2. **Baca `src/main.py`**: daftar semua step.
3. **Ikuti satu baris** (bagian 2 di atas) sambil membuka file-filenya berurutan.
4. **Jalankan test**: `pytest tests -v`. Baca `tests/test_spark_transformations.py`. Test-test ini contoh kecil yang paling mudah dipahami (data 3–7 baris, hasilnya dicek).
5. **Ubah sesuatu dan lihat efeknya.** Contoh: ganti `max_passenger_count` jadi 4 di config, jalankan test, lalu lihat test mana yang gagal dan kenapa.
6. **Jalankan stack Docker** dan trigger DAG untuk satu bulan dengan `MAX_ROWS=200000`.
7. **Sengaja buat gagal**: edit file kontrak di `src/schema_contract/contracts/yellow_schema_contract.json`, hapus satu kolom, lalu trigger DAG. Lihat gate gagal, status di control table, dan email di MailHog. Kembalikan file kontraknya, lalu clear task yang gagal di Airflow.
8. **Uji idempotency**: trigger bulan yang sama dua kali dengan `{"month": "2022-01"}`. Hitung `select count(*) from nyc_gold.trip_fact where load_month='2022-01'`. Hasilnya harus sama.

---

## 5. Pertanyaan yang kemungkinan ditanyakan mentor (dan cara menjawabnya)

**"Kenapa perlu Bronze kalau ujungnya cuma pakai Gold?"**
Supaya bisa memproses ulang tanpa menarik data dari sumber lagi, dan sebagai bukti audit isi data asli. Sumber bisa berubah atau dihapus; Bronze adalah salinan kita sendiri.

**"Apa bedanya aturan di Silver dengan Great Expectations?"**
Silver menyaring data per baris. GX menguji hasil saringan secara keseluruhan (keunikan, rentang nilai). Kalau ada bug di kode Silver, GX yang menangkapnya. Ini *defense in depth*.

**"Bagaimana kalau pipeline mati di tengah jalan?"**
- Spark menulis dengan committer v1, jadi file baru terlihat hanya kalau seluruh job sukses.
- Run berikutnya akan menimpa partisi yang sama.
- Kalau proses mati mendadak, baris control table berstatus `started` akan ditandai `failed` setelah timeout (stale detection).
- Bulan yang gagal otomatis diulang, karena bulan berikutnya dihitung dari run **sukses** terakhir.

**"Kenapa key-nya bukan auto-increment?"**
Auto-increment memberi id berbeda setiap run, jadi tidak idempotent. Selain itu, fact tidak bisa dibangun paralel tanpa lookup ke dim. Key deterministik (20220110, LocationID, hash) selalu sama.

**"Bagaimana menangani perubahan schema?"**
Schema gate mendeteksi kolom hilang, kolom baru, dan perubahan tipe, lalu menghentikan pipeline sebelum transformasi. Kalau perubahannya sah, kontrak diperbarui dengan versi baru dan alasannya di git. Kalau tidak sah, dikembalikan ke pemilik data.

**"Kenapa Uber/Lyft tidak dari BigQuery?"**
Data HV-FHV tidak ada di BigQuery public dataset, jadi diambil dari file resmi TLC. FHV juga diambil dari TLC karena di BigQuery hanya tersedia sampai 2017, sedangkan layanan lain dimuat mulai 2022. Arsitekturnya mendukung dua jenis sumber lewat `source_type` di config.

**"Bisakah menghitung waktu idle driver?"**
Tidak secara langsung, karena data tidak punya ID driver. Yang dipakai adalah proxy `net_supply = dropoff - pickup` per zona per jam, dengan asumsi dan keterbatasan yang didokumentasikan di `business_docs/business_context.md`. Menyebutkan keterbatasan seperti ini menunjukkan kamu paham datanya, bukan sekadar menjalankan kode.

**"Bagaimana kalau datanya 100x lebih besar?"**
Kode transformasi tidak perlu diubah. Cukup ganti `SPARK_MASTER` dari `local[*]` ke cluster (YARN atau Kubernetes), tambah datanode HDFS, dan setel `spark.sql.shuffle.partitions`.

---

## 6. Glosarium singkat

| Istilah | Arti |
|---|---|
| Batch | Memproses data dalam potongan (di sini per bulan), bukan real-time |
| DAG | Alur task di Airflow yang tidak boleh berputar balik |
| Partition pruning | Query hanya membaca folder partisi yang relevan |
| Dynamic partition overwrite | Hanya partisi yang ada di DataFrame yang ditimpa |
| Atomic | Terjadi seluruhnya atau tidak sama sekali |
| Idempotent | Dijalankan berkali-kali, hasilnya sama |
| Grain | Arti satu baris dalam tabel fakta |
| Conformed dimension | Dimensi yang sama dipakai banyak fact (misalnya date_dim) |
| External table | Tabel Hive yang datanya tidak ikut terhapus saat tabel di-DROP |
| Quarantine | Tempat penyimpanan baris yang gagal validasi |
| Reconciliation | Mencocokkan jumlah baris antar tahap supaya tidak ada yang hilang |
