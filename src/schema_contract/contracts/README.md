# Schema contracts

Satu file JSON per sumber: `<service>_schema_contract.json`.

- File dibuat otomatis saat bulan pertama dimuat (baseline). Setelah itu file ini jadi kontrak resmi. Commit ke git.
- Kalau gate gagal karena perubahan schema yang sah, edit file ini:
  1. tambah, ubah, atau hapus kolom di `columns`;
  2. naikkan `version`;
  3. tulis alasannya di `change_log`.
- Jangan edit kontrak hanya supaya pipeline lolos. Kalau datanya memang rusak, kembalikan ke pemilik data.

Contoh:

```json
{
  "service": "yellow",
  "version": 2,
  "baseline_month": "2022-01",
  "columns": {"vendor_id": "string", "pickup_datetime": "timestamp", "...": "..."},
  "change_log": [
    "v1: baseline dibuat otomatis dari bulan 2022-01",
    "v2: TLC menambah cbd_congestion_fee mulai 2025-01 (disetujui tim data)"
  ]
}
```
