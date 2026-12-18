# NYC Taxi Data Platform (End to End)

Batch data platform untuk data perjalanan NYC TLC: **Yellow Taxi, Green Taxi, FHV, dan High-Volume FHV (Uber/Lyft)**. Yellow dan Green diambil dari **BigQuery public dataset**, sedangkan FHV dan HV-FHV dari file Parquet resmi TLC (FHV di BigQuery hanya sampai 2017, HV-FHV tidak ada), lalu diproses berlapis (STG → Bronze → Silver → Gold) di **HDFS** memakai **Apache Spark**, divalidasi dengan **schema contract** dan **Great Expectations**, diorkestrasi **Airflow**, didaftarkan ke **Hive Metastore**, lalu ditampilkan lewat **Superset**.

> Baru pertama kali melihat project ini? Baca dulu **[docs/PANDUAN_BELAJAR.md](docs/PANDUAN_BELAJAR.md)**. Panduan itu menjelaskan setiap konsep dari nol.

## Arsitektur

```
 Sumber                     Data Lake (HDFS, Parquet)                                   Serving
┌───────────────┐   ┌──────┐   ┌────────┐  schema   ┌────────┐   GX    ┌──────────────┐   ┌───────────────┐
│ BigQuery      │──▶│ STG  │──▶│ Bronze │─contract─▶│ Silver │─gate───▶│ Gold         │──▶│ Hive Metastore│
│  yellow/green │   │ file │   │ mentah │   gate    │ bersih │         │ facts + dims │   │ (partisi)     │
│               │   │ asli │   │ /bulan │           └───┬────┘         │ star schema  │   └──────┬────────┘
│ TLC parquet   │   └──────┘   └────────┘               │ quarantine   └──────────────┘          ▼
│  fhv/hvfhv    │                                   ┌───▼────┐                            ┌───────────┐
└───────────────┘                                   │ Error  │                            │ Superset  │
                                                    └────────┘                            │ 4 dashboard│
 Airflow: 1 DAG per sumber, batch bulanan, gate gagal = stop + email alert                └───────────┘
 PostgreSQL: control table (status setiap run, count rekonsiliasi, ringkasan error)
```

| Lapisan | Lokasi HDFS | Isi |
|---|---|---|
| STG | `/nyc/stg/<service>/<service>_tripdata_YYYY-MM.parquet` | Hasil ekstraksi apa adanya |
| Bronze | `/nyc/bronze/<service>/load_month=YYYY-MM/` | Salinan mentah per bulan, tidak pernah diubah |
| Silver cleansed | `/nyc/silver/<service>/cleansed/load_month=YYYY-MM/` | Kolom standar, lolos semua aturan bisnis |
| Silver error | `/nyc/silver/<service>/error/load_month=YYYY-MM/` | Quarantine + `failed_rules`, `processing_ts`, `run_id` |
| Gold facts | `/nyc/gold/facts/<fact>/service_type=…/load_month=…/` | Star schema untuk dashboard |
| Gold dims | `/nyc/gold/dims/<dim>/` | Dimensi |

## Struktur folder

```
├── Architecture/              Keputusan arsitektur & dokumen data modeling
├── business_docs/             Konteks bisnis & kebutuhan laporan Q1
├── config/pipeline_config.yaml  SEMUA konfigurasi sumber, kolom, aturan
├── data_profiling/            Script profiling + laporan markdown (md/)
├── docs/PANDUAN_BELAJAR.md    Panduan memahami project (mulai dari sini)
├── orchestration/
│   ├── docker-compose.yaml    Seluruh stack (HDFS, Hive, Airflow, Postgres, MailHog, Superset)
│   ├── Dockerfile             Image Airflow + Java + Spark + GX + BigQuery
│   ├── dags/                  pipeline_factory.py + 1 DAG per sumber + DAG dimensi
│   ├── hive/ superset/ postgres-init/
├── secrets/                   gcp-key.json (TIDAK di-commit)
├── src/
│   ├── main.py                CLI: satu sub-command per step pipeline
│   ├── common/                config, Spark session, HDFS utils, writer idempotent
│   ├── ingestion/             BigQuery → STG, TLC download, STG → Bronze
│   ├── schema_contract/       Schema gate + contracts/*.json
│   ├── data_source_schema/    Jejak schema setiap file yang datang
│   ├── transformation/        Standarisasi kolom, aturan bisnis, Silver
│   ├── quality_gate/          Great Expectations gate
│   ├── loading/               dims/, facts/, load_gold.py, hive_register.py
│   └── audit/                 Control table (PostgreSQL)
├── superset/dashboard_queries.sql  Query 4 dashboard
└── tests/                     pytest: logika murni + Spark + GX
```

## Cara menjalankan

> Tutorial langkah demi langkah (Docker Engine di WSL2, BigQuery, `.env`, PostgreSQL) ada di **[docs/TUTORIAL_SETUP.md](docs/TUTORIAL_SETUP.md)**.

### 0. Prasyarat
- **Docker Desktop** (Windows: aktifkan WSL2). Alokasikan RAM ±10–12 GB di Settings → Resources.
- **Akun Google Cloud**: buat project, aktifkan BigQuery API, buat service account. Langkahnya ada di [secrets/README.md](secrets/README.md). Query ke public dataset gratis sampai 1 TB per bulan.

### 1. Konfigurasi
```powershell
copy .env.example .env          # isi GCP_PROJECT_ID
# simpan service account JSON di secrets\gcp-key.json
```

### 2. Nyalakan stack
```powershell
cd orchestration
docker compose up -d --build
# opsional, dashboard:
docker compose --profile bi up -d --build
```
Build pertama memakan waktu 10–20 menit. Cek semua container dengan `docker compose ps`.

### 3. (Disarankan) cek tabel BigQuery dulu
```powershell
docker compose exec airflow-scheduler python -m src.main inspect-source --service yellow --month 2022-01
```
Perintah ini menampilkan daftar tabel dan kolom asli di BigQuery. Kalau nama kolomnya berbeda dari `candidates` di `config/pipeline_config.yaml`, tambahkan namanya di sana.

### 4. Jalankan pipeline
Buka Airflow di http://localhost:8080 (login `admin` / `admin`), lalu:
1. Unpause dan trigger **`nyc_gold_dimensions`** sekali untuk membangun dimensi.
2. Unpause **`nyc_yellow_pipeline`** (juga green, fhv, hvfhv). Bulan yang dimuat ditentukan otomatis dari control table. Untuk memilih bulan tertentu, pakai **Trigger DAG w/ config**: `{"month": "2022-03"}`.

Bisa juga satu step manual lewat CLI (berguna saat debugging):
```powershell
docker compose exec airflow-scheduler python -m src.main silver --service yellow --month 2022-01 --run-id manual_1
```

### 5. Lihat hasil
| Apa | Di mana |
|---|---|
| Status run | `docker compose exec postgres psql -U pipeline -d pipeline -c "select * from pipeline_control.v_run_monitoring"` |
| Ringkasan error per aturan | tabel `pipeline_control.error_summary` |
| File di HDFS | http://localhost:9870 → Utilities → Browse the file system |
| Hasil GX | `quality_reports/<service>_<month>.json` |
| Email alert | http://localhost:8025 (MailHog) |
| Query SQL Gold | `docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 -e "select count(*) from nyc_gold.trip_fact"` |
| Dashboard | Superset http://localhost:8088. Tambahkan database `hive://hive@hiveserver2:10000/nyc_gold`, lalu pakai query di `superset/dashboard_queries.sql` |

### Database control table (PostgreSQL)

Strukturnya disamakan dengan repo acuan. Tabel `pipeline_control.run_log` punya kolom `run_id` (PK), `pipeline_name` (`YELLOW_PIPELINE`, …), `loading_date`, `source_count`, `cleansed_count`, `error_count`, `status` (`started`/`success`/`failed`), `started_time`, dan `finished_time`. Ada tambahan kolom `current_step`, `gx_success`, dan `error_message`. DDL lengkapnya di [src/audit/control_table_sql.sql](src/audit/control_table_sql.sql).

Akses dari laptop (port 5432 dibuka ke host):

| | |
|---|---|
| Host / Port | `localhost` / `5432` |
| Database | `pipeline` |
| User / Password | `pipeline` / `pipeline` |

Bisa lewat DBeaver atau pgAdmin, atau lewat terminal:

```powershell
docker compose exec postgres psql -U pipeline -d pipeline
```

Query yang berguna:

```sql
SELECT * FROM pipeline_control.run_log ORDER BY started_time DESC;  -- semua run
SELECT * FROM pipeline_control.v_run_monitoring;                    -- volume, rejection rate, durasi
SELECT * FROM pipeline_control.v_next_loading_date;                 -- bulan berikutnya per pipeline
SELECT * FROM pipeline_control.error_summary;                       -- jumlah error per aturan
```

### 6. Test
```powershell
docker compose exec airflow-scheduler pytest /opt/project/tests -v
```

## Fitur utama (dan di mana kodenya)

| # | Fitur | File |
|---|---|---|
| 1 | Profiling sumber data | [data_profiling/profile_source.py](data_profiling/profile_source.py) |
| 2 | Data modeling (star schema, 10 dim, 4 fact) | [Architecture/data_modeling.md](Architecture/data_modeling.md), [src/loading/](src/loading/) |
| 3 | HDFS data lake berlapis | [src/common/hdfs_utils.py](src/common/hdfs_utils.py), [src/common/config.py](src/common/config.py) |
| 4 | Schema contract gate | [src/schema_contract/schema_check.py](src/schema_contract/schema_check.py) |
| 5 | Quarantine (error tidak pernah hilang) | [src/transformation/rules.py](src/transformation/rules.py) |
| 6 | Great Expectations gate | [src/quality_gate/](src/quality_gate/) |
| 7 | Facts, dims, dan sinkronisasi Hive Metastore | [src/loading/load_gold.py](src/loading/load_gold.py), [src/loading/hive_register.py](src/loading/hive_register.py) |
| 8 | Control table per run | [src/audit/](src/audit/) |
| 9 | Alert email saat gagal | [orchestration/dags/mail_notification_msg.py](orchestration/dags/mail_notification_msg.py) |
| 10 | Idempotency | [Architecture/architecture_decisions.md](Architecture/architecture_decisions.md) bagian ADR-06 |

## Troubleshooting
- **Schema contract gate gagal**: memang begitu tujuannya. Baca pesan error-nya (kolom hilang, kolom baru, atau tipe berubah). Kalau perubahannya sah, perbarui `src/schema_contract/contracts/<service>_schema_contract.json` lalu clear task-nya di Airflow.
- **`Run ... masih berjalan`**: ada run lain dengan status `started`. Tunggu sampai selesai, atau tunggu timeout stale (180 menit).
- **Spark kehabisan memori**: kecilkan `MAX_ROWS` atau naikkan `SPARK_DRIVER_MEMORY` di `.env`.
- **Tabel BigQuery tidak ditemukan**: cek daftar tabel dengan `inspect-source`, lalu sesuaikan `table` dan `start_month` di config.
- **Container hive-metastore restart terus**: lihat `docker compose logs hive-metastore`. Biasanya Postgres belum siap. Jalankan `docker compose restart hive-metastore`.
