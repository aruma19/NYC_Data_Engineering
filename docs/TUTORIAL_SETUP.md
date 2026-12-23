# Tutorial Setup & Menjalankan Project (Windows + WSL2 + Docker Engine)

Urutan: **A. Docker Engine → B. BigQuery → C. File .env → D. Jalankan → E. PostgreSQL → F. Cek hasil**.
Perkiraan waktu: 1–2 jam untuk pertama kali (sebagian besar menunggu download).

**Kebutuhan:** Windows 10/11 64-bit, RAM minimal 16 GB (Docker akan memakai sekitar 10 GB), ruang kosong sekitar 30 GB di drive E:.

---

## A. Install Docker Engine (tanpa Docker Desktop)

Docker Engine hanya jalan di Linux. Di Windows, Linux disediakan oleh **WSL2** (Windows Subsystem for Linux).

### A1. Install WSL2 + Ubuntu langsung di drive E:
Buka **PowerShell sebagai Administrator** (klik kanan Start → Terminal (Admin)):

```powershell
wsl --update
wsl --install -d Ubuntu --location E:\WSL\Ubuntu
```

- Restart laptop kalau diminta.
- Setelah restart, jendela Ubuntu terbuka dan meminta **username** dan **password** Linux. Bebas diisi, tapi password-nya jangan lupa (dipakai untuk `sudo`).
- Kalau muncul error `--location` tidak dikenal, versi WSL lu masih lama. Jalankan `wsl --install -d Ubuntu`, lalu pindahkan ke E: dengan perintah ini (di PowerShell Admin):
  ```powershell
  wsl --shutdown
  wsl --export Ubuntu E:\WSL\ubuntu.tar
  wsl --unregister Ubuntu
  wsl --import Ubuntu E:\WSL\Ubuntu E:\WSL\ubuntu.tar
  ```
  Setelah `--import`, default user-nya root. Itu tidak masalah untuk tutorial ini.

Cek di PowerShell:
```powershell
wsl -l -v      # Ubuntu harus VERSION 2
```

### A2. Batasi RAM WSL (opsional, disarankan)
Buat file `C:\Users\<nama-user-lu>\.wslconfig` berisi:
```ini
[wsl2]
memory=12GB
processors=4
```
Lalu jalankan `wsl --shutdown` di PowerShell, dan buka Ubuntu lagi.

### A3. Install Docker Engine di dalam Ubuntu
Buka aplikasi **Ubuntu** dari Start Menu. Semua perintah di bawah dijalankan di terminal Ubuntu:

```bash
sudo apt update && sudo apt upgrade -y
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER
```

Tutup terminal Ubuntu, buka lagi (supaya grup `docker` aktif), lalu cek:
```bash
docker --version
docker compose version
docker run --rm hello-world      # harus muncul "Hello from Docker!"
```

Kalau muncul error `Cannot connect to the Docker daemon`, jalankan `sudo service docker start`.

---

## B. Google Cloud & BigQuery

### B1. Buat project
1. Buka https://console.cloud.google.com dan login pakai akun Gmail.
2. Klik pemilih project di kiri atas → **New Project** → isi nama, misalnya `nyc-taxi-pipeline` → **Create**.
3. Catat **Project ID**-nya (bisa berbeda dari nama, contoh: `nyc-taxi-pipeline-123456`). Nilai ini masuk ke `.env`.

### B2. Aktifkan BigQuery (Sandbox, gratis tanpa kartu kredit)
1. Buka https://console.cloud.google.com/bigquery dengan project tadi terpilih.
2. Kalau muncul tawaran sandbox, terima. Kuotanya 1 TB query per bulan, gratis.
3. Aktifkan dua API ini (klik **Enable** di masing-masing halaman):
   - https://console.cloud.google.com/apis/library/bigquery.googleapis.com
   - https://console.cloud.google.com/apis/library/bigquerystorage.googleapis.com

### B3. Coba query public dataset
Di halaman BigQuery, klik **+ (Compose new query)**, lalu tempel:
```sql
SELECT COUNT(*) AS jumlah_trip
FROM `bigquery-public-data.new_york_taxi_trips.tlc_yellow_trips_2022`;
```
Klik **Run**. Kalau keluar angka, akses BigQuery lu sudah jalan.

Untuk melihat daftar tabel yang tersedia: panel kiri → **+ Add** → **Star a project by name** → ketik `bigquery-public-data` → buka `new_york_taxi_trips`.

### B4. Buat service account + key (kredensial untuk pipeline)
1. Buka **IAM & Admin → Service Accounts**: https://console.cloud.google.com/iam-admin/serviceaccounts
2. **+ Create service account** → nama: `nyc-pipeline` → **Create and continue**.
3. Tambahkan role:
   - **BigQuery Job User**
   - **BigQuery Read Session User**
   - Klik **Continue** → **Done**.
4. Klik service account yang baru dibuat → tab **Keys** → **Add key** → **Create new key** → **JSON** → **Create**. File JSON akan terunduh.
5. Rename file itu jadi `gcp-key.json`, lalu pindahkan ke folder project:
   `E:\Job\MagangHub Bluebird\NYC_Trips_DataEngineering\secrets\gcp-key.json`

> ⚠️ File ini ibarat password. Jangan dikirim ke siapa pun dan jangan di-commit ke GitHub. Folder `secrets/` sudah ada di `.gitignore`.

**Kalau tombol "Create new key" ditolak** (kebijakan organisasi), pakai login akun pribadi sebagai gantinya. Di terminal Ubuntu:
```bash
sudo apt install -y google-cloud-cli || sudo snap install google-cloud-cli --classic
gcloud auth application-default login          # buka link yang muncul, login, salin kode
cp ~/.config/gcloud/application_default_credentials.json \
   "/mnt/e/Job/MagangHub Bluebird/NYC_Trips_DataEngineering/secrets/gcp-key.json"
```

---

## C. Mengisi file `.env`

File `.env` ada di root project. Isinya **hanya** baris `NAMA=nilai` (tanpa spasi di sekitar `=`, tanpa tanda kutip):

```ini
# Project ID dari langkah B1 (BUKAN nama project)
GCP_PROJECT_ID=nyc-taxi-pipeline-123456

# Email tujuan alert. Di lokal semua email masuk ke MailHog, jadi alamat apa pun boleh
ALERT_EMAIL=emailmu@gmail.com

# Jumlah baris per bulan (sampel tersebar merata sebulan penuh). 200000 untuk percobaan, 0 = semua (±2,5 juta Yellow, ±15 juta HV-FHV)
MAX_ROWS=200000

# Memori Spark. 3g cukup untuk MAX_ROWS=200000; naikkan ke 6g kalau MAX_ROWS=0
SPARK_DRIVER_MEMORY=3g

# Biarkan
AIRFLOW_UID=50000
```

| Variabel | Fungsi | Dipakai di |
|---|---|---|
| `GCP_PROJECT_ID` | project yang "membayar" query BigQuery (gratis di sandbox) | `src/ingestion/bigquery_extractor.py` |
| `ALERT_EMAIL` | penerima email alert | `orchestration/dags/mail_notification_msg.py` |
| `MAX_ROWS` | jumlah sampel per bulan saat development (diambil merata, bukan N baris pertama) | `src/ingestion/bigquery_extractor.py`, `src/ingestion/tlc_downloader.py` |
| `SPARK_DRIVER_MEMORY` | RAM untuk Spark | `src/common/spark_session.py` |
| `AIRFLOW_UID` | user ID di container Airflow | `docker-compose.yaml` |

---

## D. Menjalankan pipeline

### D1. Nyalakan semua service
Di terminal **Ubuntu**:
```bash
cd "/mnt/e/Job/MagangHub Bluebird/NYC_Trips_DataEngineering/orchestration"
docker compose up -d --build
```
Build pertama memakan 10–20 menit. Setelah selesai, cek statusnya:
```bash
docker compose ps
```
Semua service harus `running`/`healthy`, kecuali `airflow-init` yang memang berstatus `exited (0)` setelah selesai. Kalau ada yang bermasalah, lihat log-nya:
```bash
docker compose logs -f hive-metastore      # ganti dengan nama service yang bermasalah
```

### D2. Cek koneksi BigQuery dari dalam container
```bash
docker compose exec airflow-scheduler python -m src.main inspect-source --service yellow --month 2022-01
```
Perintah ini menampilkan daftar tabel dan kolom asli. Kalau ada nama kolom yang tidak tercantum di `candidates` pada `config/pipeline_config.yaml`, tambahkan di sana.

### D3. Buka Airflow
Buka browser Windows ke **http://localhost:8080**, login `admin` / `admin`.

1. **Dimensi dulu (sekali saja).** Cari DAG `nyc_gold_dimensions` → aktifkan toggle di kiri → klik ▶ **Trigger DAG**. Tunggu sampai kotaknya hijau.
2. **Pipeline Yellow.** Buka DAG `nyc_yellow_pipeline` → aktifkan toggle → ▶ → **Trigger DAG w/ config** → isi:
   ```json
   {"month": "2022-01"}
   ```
   → **Trigger**.
3. Buka tab **Graph** untuk melihat task berjalan satu per satu: `start_run → extract_to_stg → load_bronze → schema_contract_gate → silver_transform → gx_quality_gate → load_gold → register_hive_partitions → mark_success`.
4. Kalau ada kotak merah: klik kotaknya → **Logs** untuk membaca error-nya. Setelah diperbaiki, klik kotak itu → **Clear** untuk menjalankannya ulang.
5. Ulangi untuk `nyc_green_pipeline`, `nyc_fhv_pipeline`, dan `nyc_hvfhv_pipeline` (semuanya `{"month": "2022-01"}`). FHV dan HV-FHV diunduh otomatis dari website TLC, tidak perlu download manual.

**Alternatif lewat terminal:**
```bash
docker compose exec airflow-scheduler airflow dags unpause nyc_yellow_pipeline
docker compose exec airflow-scheduler airflow dags trigger nyc_yellow_pipeline --conf '{"month": "2022-01"}'
```

### D4. Menjalankan satu step manual (untuk debugging)
```bash
docker compose exec airflow-scheduler python -m src.main silver --service yellow --month 2022-01 --run-id coba_manual
```
Daftar semua step ada di docstring `src/main.py`.

### D5. Menjalankan test
```bash
docker compose exec airflow-scheduler pytest /opt/project/tests -v
```

### D6. Mematikan
```bash
docker compose down        # stop. Data tetap tersimpan di volume
docker compose down -v     # stop + HAPUS semua data (HDFS, Postgres). Hati-hati
```

---

## E. Masuk ke PostgreSQL (control table)

| | |
|---|---|
| Host | `localhost` |
| Port | `5432` |
| Database | `pipeline` |
| User / Password | `pipeline` / `pipeline` |

### E1. Lewat terminal
```bash
docker compose exec postgres psql -U pipeline -d pipeline
```
Di prompt `pipeline=>`, ketik/tempel **satu perintah per kali**, lalu Enter.
Perintah yang diawali `\` (seperti `\dt`, `\q`) tidak boleh diberi komentar `--` di baris yang sama: psql akan menganggap sisa baris sebagai argumen.

```sql
-- daftar tabel dan view
\dt pipeline_control.*
\dv pipeline_control.*

-- riwayat run
SELECT run_id, pipeline_name, loading_date, status, source_count, cleansed_count, error_count FROM pipeline_control.run_log;

-- volume, rejection rate, durasi
SELECT * FROM pipeline_control.v_run_monitoring;

-- bulan berikutnya per pipeline
SELECT * FROM pipeline_control.v_next_loading_date;

-- jumlah error per aturan
SELECT * FROM pipeline_control.error_summary;

-- keluar
\q
```

Tanpa masuk ke prompt psql, satu query juga bisa langsung dijalankan dari terminal Ubuntu:
```bash
docker compose exec postgres psql -U pipeline -d pipeline -c "SELECT * FROM pipeline_control.v_run_monitoring;"
```

### E2. Lewat aplikasi (opsional, DBeaver gratis)
DBeaver tidak wajib; cara E1 sudah cukup. Alternatif lain: extension **PostgreSQL** (Microsoft) atau **SQLTools** + driver PostgreSQL di VS Code, dengan data koneksi yang sama.

1. Download dari https://dbeaver.io/download dan install di Windows.
2. **New Database Connection** → **PostgreSQL** → isi host, port, database, user, dan password sesuai tabel di atas → **Test Connection** (DBeaver akan menawarkan download driver; klik setuju) → **Finish**.
3. Buka `pipeline` → `Schemas` → `pipeline_control` → `Tables` / `Views`.

> Database `airflow` (user `airflow` / `airflow`) berisi metadata Airflow sendiri. Tidak perlu diutak-atik.

---

## F. Cek hasil di tempat lain

| Apa | Alamat |
|---|---|
| File di HDFS (STG / Bronze / Silver / Gold) | http://localhost:9870 → **Utilities → Browse the file system** → `/nyc` |
| Email alert & peringatan | http://localhost:8025 (MailHog) |
| Laporan Great Expectations | folder `quality_reports/` di project |
| Kontrak schema yang terbentuk | `src/schema_contract/contracts/` (commit file ini ke git) |
| Query SQL tabel Gold | `docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 -e "SELECT service_type, COUNT(*) FROM nyc_gold.trip_fact GROUP BY service_type"` |
| Dashboard (opsional) | `docker compose --profile bi up -d --build`, lalu http://localhost:8088 (`admin`/`admin`) → **Settings → Database Connections → + Database** → pilih **Apache Hive** → URI `hive://hive@hiveserver2:10000/nyc_gold` → gunakan query di `superset/dashboard_queries.sql` |
| Dashboard 5 Data Health | Superset → **Settings → Database Connections → + Database** → **PostgreSQL** → URI `postgresql://pipeline:pipeline@postgres:5432/pipeline` → gunakan query di `superset/data_health_queries.sql` |
| Laporan profiling data | `docker compose exec airflow-scheduler python -m src.main profile --service yellow --month 2022-01` → hasil di `data_profiling/md/` (bagian *Catatan analis* tidak tertimpa saat dibuat ulang) |

---

## Masalah umum

| Gejala | Solusi |
|---|---|
| `Cannot connect to the Docker daemon` | `sudo service docker start` |
| Container mati sendiri / `Killed` / laptop sangat lambat | RAM kurang. Kecilkan `MAX_ROWS`, naikkan `memory` di `.wslconfig`, dan jangan nyalakan Superset |
| `extract_to_stg` gagal: `403` / `Access Denied` | Cek `GCP_PROJECT_ID` (harus ID, bukan nama), role service account, dan API yang sudah di-enable (langkah B2–B4) |
| `extract_to_stg` gagal: `Not found: Table` | Tabel tahun itu tidak ada. Lihat daftar tabel di BigQuery (langkah B3), lalu ganti bulan atau ubah `table`/`start_month` di config |
| `schema_contract_gate` gagal | Schema berubah dari baseline. Baca pesannya; kalau perubahannya sah, edit file kontrak di `src/schema_contract/contracts/` lalu **Clear** task |
| `start_run` gagal: `masih berjalan` | Ada run lain yang belum selesai. Tunggu, atau tunggu 3 jam sampai otomatis ditandai stale |
| `hive-metastore` restart terus | `docker compose restart hive-metastore` (biasanya Postgres belum siap saat start pertama) |
| Dashboard Superset timeout / grafik error saat dibuka bersamaan | Hive di sini memakai Tez *local mode* yang tidak bisa menjalankan query paralel. `orchestration/superset/superset_config.py` sudah membuat query antre dan menyimpan cache 24 jam. Pembukaan pertama 15–35 detik itu normal; setelah pipeline dijalankan ulang, pilih **... → Force refresh** di dashboard |
| Port sudah dipakai (`address already in use`) | Ada aplikasi lain di port itu (misalnya PostgreSQL lokal di 5432). Matikan aplikasinya, atau ubah port kiri di `docker-compose.yaml`, misalnya `"5433:5432"` |
