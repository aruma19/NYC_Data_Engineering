# secrets/

Taruh file service account Google Cloud di sini dengan nama **`gcp-key.json`**.
Folder ini sudah masuk `.gitignore`, jadi isinya tidak akan ter-commit.

Cara membuatnya:
1. Buka https://console.cloud.google.com, lalu pilih atau buat project.
2. Masuk ke **APIs & Services → Library**, lalu aktifkan **BigQuery API** dan **BigQuery Storage API**.
3. Masuk ke **IAM & Admin → Service Accounts → Create service account**.
4. Beri role **BigQuery Job User** dan **BigQuery Read Session User**.
5. Di halaman service account itu, buka **Keys → Add key → JSON**. File JSON akan terunduh.
6. Rename file itu menjadi `gcp-key.json` dan pindahkan ke folder ini.
