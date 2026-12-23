# Architecture Decision Records (ADR)

Setiap keputusan ditulis dengan format: **Konteks → Keputusan → Alasan → Konsekuensi**. Bagian *Alternatif* mencatat opsi yang ditolak.

---

## ADR-01: Medallion architecture (STG → Bronze → Silver → Gold)

**Konteks.** Data sumber kotor: ada trip dengan dropoff sebelum pickup, jarak 0, tarif negatif, dan duplikat. Analis butuh data bersih, tapi data mentah tetap harus bisa dilacak.

**Keputusan.** Data disimpan dalam empat lapisan:
- **STG**: hasil ekstraksi apa adanya.
- **Bronze**: salinan mentah yang dipartisi per bulan dan tidak pernah diubah.
- **Silver**: kolom standar, dipisah menjadi data bersih dan quarantine.
- **Gold**: star schema siap dashboard.

**Alasan.** Kalau ditemukan bug transformasi, kita cukup memproses ulang dari Bronze tanpa menarik ulang dari BigQuery (hemat biaya dan waktu). Setiap lapisan juga punya satu tanggung jawab yang jelas.

**Konsekuensi.** Storage berlipat sekitar tiga kali. Di HDFS lokal ini dapat diterima.

---

## ADR-02: Sumber data dari BigQuery public dataset (+ TLC untuk FHV dan HV-FHV)

**Konteks.** Mentor meminta data diambil dari BigQuery dataset, tapi tidak mewajibkan semuanya dari sana. Tabel `bigquery-public-data.new_york_taxi_trips.tlc_*_trips_<tahun>` berisi Yellow dan Green (sampai 2023), serta FHV yang **hanya sampai 2017**. Data HV-FHV (Uber/Lyft) tidak tersedia sama sekali.

**Keputusan.**
- Yellow dan Green diambil dari BigQuery, mulai 2022-01.
- FHV dan HV-FHV diunduh dari file Parquet resmi TLC, juga mulai 2022-01, supaya keempat layanan mencakup periode yang sama dan bisa dibandingkan.
- Sumber per layanan dipilih lewat `source_type` di config (`bigquery` / `tlc_parquet`), jadi pindah sumber tidak perlu mengubah kode.
- Ekstraksi membaca schema tabel dulu (gratis), lalu memfilter satu bulan. Filter memakai `data_file_year/month` kalau kolomnya ada; kalau tidak, memakai `DATE(pickup_datetime)`.
- Hasil query di-stream per halaman ke Parquet.

**Alasan.**
- Membaca schema dulu membuat extractor tahan terhadap perbedaan nama kolom antar tahun.
- Streaming mencegah kehabisan RAM pada data jutaan baris.
- `MAX_ROWS` disediakan untuk development di laptop. Sampelnya **tersebar merata**, bukan N baris pertama: BigQuery memakai `ORDER BY FARM_FINGERPRINT(TO_JSON_STRING(t)) LIMIT N`, file TLC memakai sampel sistematis (setiap `total/N` baris). Versi awal yang memakai N baris pertama membuat FHV hanya berisi 1–6 Januari, HV-FHV hanya 1 Januari, dan Yellow didominasi trip bandara, sehingga angka dashboard tidak mewakili sebulan. Kedua cara sampling deterministik, jadi rerun tetap menghasilkan data yang sama (ADR-06).

**Alternatif ditolak.**
- *BigQuery export ke GCS lalu download*: butuh bucket dan izin tambahan.
- *Spark BigQuery connector*: butuh jar tambahan dan kredensial di setiap executor.

---

## ADR-03: Schema contract gate di antara Bronze dan Silver

**Konteks.** TLC kadang menambah kolom (misalnya `cbd_congestion_fee` di 2025), mengganti nama, atau mengubah tipe. Kalau perubahan ini tidak terdeteksi, transformasi gagal di tengah jalan, atau lebih buruk lagi, menghasilkan data salah secara diam-diam.

**Keputusan.**
- Kontrak disimpan sebagai JSON per sumber yang di-versioning di git (`src/schema_contract/contracts/`).
- Bulan pertama yang dimuat menjadi baseline.
- Schema file Bronze dibandingkan dengan kontrak. Kolom hilang, kolom baru, atau tipe berubah membuat pipeline berhenti dan mengirim alert.
- Schema yang datang selalu disimpan di `src/data_source_schema/` sebagai jejak audit.

**Alasan.** *Fail fast*: lebih murah berhenti di menit pertama daripada gagal di menit ke-40. Perubahan kontrak menjadi keputusan sadar yang tercatat di git (`change_log`).

**Konsekuensi.** Perubahan sah tetap butuh intervensi manual: edit kontrak lalu rerun. Ini disengaja.

---

## ADR-04: Quarantine, bukan buang

**Konteks.** Baris yang melanggar aturan bisnis tidak boleh masuk dashboard, tapi juga tidak boleh hilang. Tim bisnis perlu tahu seberapa besar masalah data, dan aturan bisa saja keliru.

**Keputusan.**
- Setiap aturan dievaluasi per baris.
- Baris yang gagal minimal satu aturan masuk `silver/<service>/error/` beserta `failed_rules` (semua aturan yang dilanggar), `processing_ts`, dan `run_id`.
- Ringkasan jumlah per aturan disimpan di `pipeline_control.error_summary`.
- Duplikat persis: salinan pertama dipertahankan, salinan berikutnya dikarantina dengan aturan `duplicate_record`.
- Kondisi aturan yang bernilai NULL dianggap gagal (`coalesce(cond, false)`).

**Alasan.** Rekonsiliasi `source = cleansed + error` dapat dibuktikan, dan aturan yang terlalu ketat bisa dievaluasi ulang dari data quarantine.

---

## ADR-05: Great Expectations gate di antara Silver dan Gold

**Konteks.** Aturan Silver menyaring data. Tapi siapa yang menjamin kode Silver-nya benar?

**Keputusan.**
- GX memvalidasi partisi Silver cleansed bulan berjalan: not null, unique `trip_id`, rentang nilai, `dropoff > pickup`, dan value set.
- Satu expectation gagal sudah cukup untuk menghentikan task. Gold tidak diisi dan alert terkirim.
- Hasil lengkap disimpan di `quality_reports/`.

**Alasan.** *Defense in depth*. GX menguji hasil, independen dari implementasi aturan. Dibuktikan di `tests/test_gx_gate.py`: kalau aturan Silver "lupa" dijalankan, GX menangkapnya.

---

## ADR-06: Idempotency, run 100 kali hasilnya tetap sama

| Lapisan | Mekanisme |
|---|---|
| STG | Path deterministik per bulan. Upload ke `*._tmp`, lalu `rename` (operasi metadata NameNode yang atomic). |
| Bronze | Copy ke folder `_tmp`, hapus target, lalu rename. |
| Silver / Gold facts | `mode("overwrite")` + `spark.sql.sources.partitionOverwriteMode=dynamic`: hanya partisi `load_month` (dan `service_type`) milik run ini yang ditimpa. |
| Partisi kosong | `write_partition()` menghapus partisi secara eksplisit kalau hasilnya 0 baris. Tanpa ini, data basi dari run sebelumnya tertinggal karena dynamic overwrite tidak menyentuh partisi yang tidak ada di DataFrame. |
| Commit | `mapreduce.fileoutputcommitter.algorithm.version=1`: file baru dipindah ke lokasi final setelah semua task Spark sukses, jadi tidak ada partial write. |
| Key | `trip_id` = SHA-256 dari isi baris; `date_key`, `zone_key`, dan lainnya diturunkan dari nilai. Tidak ada sequence/auto-increment, jadi run ulang menghasilkan key yang sama. |
| Dims | Tulis ke `_tmp` lalu rename. `hvfhv_base_dim` di-merge (lama ∪ baru → distinct). |
| Hive | `CREATE ... IF NOT EXISTS`, `ADD IF NOT EXISTS PARTITION`. |
| Control table | `INSERT ... ON CONFLICT (run_id) DO UPDATE`: rerun menimpa barisnya sendiri. |
| Konkurensi | `max_active_runs=1` per DAG. `start_run` menolak kalau ada run lain berstatus `started`. Partisi Gold dipisah per `service_type`, jadi DAG berbeda tidak saling menimpa. |

Prasyarat penting: transformasi harus deterministik. Tidak ada `current_timestamp()` di kolom bisnis; hanya di `processing_ts` milik tabel error.

---

## ADR-07: Control table di PostgreSQL, bukan HDFS

**Konteks.** Satu run memperbarui statusnya berkali-kali: started, step, count, success/failed.

**Keputusan.** Tabel `pipeline_control.run_log` di database `pipeline` (terpisah dari metadata Airflow), satu baris per run. Kolom, primary key `run_id`, CHECK status, index `idx_run_log_pipeline`, dan timeout stale 3 jam disamakan dengan repo acuan. Ada tiga kolom tambahan: `current_step`, `gx_success`, dan `error_message`.

**Satu perbedaan yang disengaja.** Airflow memberi `run_id` yang sama ke DAG-DAG yang terjadwal di waktu yang sama, misalnya `scheduled__2024-02-01T00:00:00+00:00`. Kalau `run_id` Airflow dipakai mentah sebagai primary key, baris yellow dan green akan saling menimpa. Karena itu, nilai yang disimpan adalah `<PIPELINE_NAME>__<run_id Airflow>`.

**Alasan.** Parquet/HDFS tidak dirancang untuk update baris kecil. Database terpisah dari metadata Airflow supaya upgrade atau reset Airflow tidak menghapus histori pipeline.

Pengaman yang dipasang:
- **Stale run**: baris `started` yang lebih tua dari timeout ditandai `failed`.
- **Konkurensi**: `start_run` menolak run baru kalau ada run lain yang masih `started`.
- **Rekonsiliasi**: `mark_success` menurunkan status ke `failed` kalau `source != cleansed + error`.
- **Monitoring**: view `v_run_monitoring` menghitung perubahan volume vs rata-rata 7 run sukses sebelumnya, rejection rate, dan durasi. `mark_success` mengirim **email peringatan** kalau volume berubah lebih dari ±50% (run tetap sukses).
- **Bulan berikutnya**: view `v_next_loading_date`.

---

## ADR-08: Satu DAG per sumber, batch bulanan

**Keputusan.**
- Empat DAG identik dibuat oleh `pipeline_factory.py`.
- Rantai task: `start_run → extract → bronze → schema gate → silver → GX gate → gold → register → mark_success`, ditambah `mark_failed` dengan `trigger_rule=one_failed`.
- Bulan ditentukan oleh control table: bulan setelah run sukses terakhir. Bisa di-override lewat `dag_run.conf`.

**Alasan.**
- Kegagalan FHV tidak menghentikan Yellow.
- Backfill bisa dilakukan per sumber.
- Run yang gagal tidak menggeser bulan, jadi run berikutnya otomatis mengulang bulan itu.
- Gate diset `retries=0` (kegagalan deterministik, retry tidak berguna); extract diset `retries=2` (jaringan).

---

## ADR-09: Spark local mode di dalam container Airflow

**Konteks.** Project ini berjalan di laptop.

**Keputusan.** PySpark berjalan dalam mode `local[*]` di container scheduler (LocalExecutor). Setiap step adalah perintah CLI `python -m src.main <step>` yang dipanggil `BashOperator`.

**Alasan.** Tidak perlu cluster Spark atau SSH. CLI yang sama bisa dijalankan manual untuk debugging. Untuk produksi, cukup ganti `SPARK_MASTER` ke cluster (YARN/K8s) tanpa mengubah kode transformasi.

**Konsekuensi.** `AIRFLOW__CORE__PARALLELISM=2` membatasi jumlah Spark yang hidup bersamaan supaya RAM cukup.

---

## ADR-10: Hive external tables + registrasi partisi eksplisit

**Keputusan.**
- Semua tabel Gold adalah `EXTERNAL TABLE ... STORED AS PARQUET LOCATION 'hdfs://...'`.
- Setelah Gold sukses, partisi bulan itu didaftarkan dengan `ALTER TABLE ADD IF NOT EXISTS PARTITION`.
- Kalau kolom fact berubah, tabel di-drop dan dibuat ulang, lalu `RECOVER PARTITIONS`. Ini aman karena tabelnya external, jadi data tidak ikut terhapus.

**Alasan.** Mendaftarkan satu partisi jauh lebih murah daripada `MSCK REPAIR` yang memindai seluruh folder. External table memisahkan siklus hidup metadata dari data.

---

## ADR-11: Konfigurasi terpusat dan kode generik

**Keputusan.** Nama kolom sumber (`candidates`), tipe, kolom wajib, `fill_zero`, dan batas aturan bisnis semuanya ada di `config/pipeline_config.yaml`. Kode transformasi sama untuk keempat sumber.

**Alasan.**
- Menambah sumber atau menyesuaikan nama kolom cukup lewat config, tanpa menyalin empat file Python yang hampir identik.
- Nama kolom BigQuery (`pickup_location_id`, STRING) dan TLC (`PULocationID`, INT64) bisa ditangani oleh kode yang sama.
