"""
FILE   : src/ingestion/bigquery_extractor.py
FUNGSI : Mengambil satu bulan data trip dari BigQuery public dataset
         (bigquery-public-data.new_york_taxi_trips) ke file Parquet lokal.
DIPAKAI: extract_to_stg.py (yellow, green, fhv), zone_dim.py (tabel zona),
         src/main.py perintah inspect-source.

Alur:
1. Baca SCHEMA tabel (gratis, tidak menjalankan query) untuk tahu nama
   kolom yang tersedia.
2. Susun filter bulan:
   - kalau tabel punya kolom data_file_year & data_file_month -> pakai itu
     (persis "file bulanan" versi TLC);
   - kalau tidak, filter DATE(pickup) dalam rentang bulan tersebut.
3. Jalankan query, hasilnya di-stream per halaman (Arrow RecordBatch) dan
   ditulis ke Parquet sedikit demi sedikit, jadi RAM tidak meledak.

Catatan biaya: query ke public dataset ditagih ke project GCP kamu
(gratis s/d 1 TB per bulan). Satu bulan Yellow Taxi biasanya beberapa GB.
"""
from __future__ import annotations

import logging
import os

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import column_spec, load_config, source_config
from src.common.months import month_bounds

log = logging.getLogger(__name__)

# Tipe BigQuery yang tidak berguna untuk analisis trip dan berat untuk Spark
_SKIP_TYPES = {"GEOGRAPHY", "RECORD", "STRUCT", "JSON"}


def _client():
    """Buat BigQuery client. Kredensial dibaca dari GOOGLE_APPLICATION_CREDENTIALS
    (secrets/gcp-key.json), project billing dari env GCP_PROJECT_ID."""
    from google.cloud import bigquery

    project = os.environ.get(load_config()["bigquery"]["project_env"])
    if not project:
        raise RuntimeError("GCP_PROJECT_ID belum di-set (project untuk billing BigQuery)")
    return bigquery.Client(project=project)


def table_id(service: str, month: str) -> str:
    """Nama lengkap tabel BigQuery untuk service & bulan.

    Contoh: table_id("yellow", "2022-01")
            -> "bigquery-public-data.new_york_taxi_trips.tlc_yellow_trips_2022"
    """
    year = month.split("-")[0]
    dataset = load_config()["bigquery"]["dataset"]
    return f"{dataset}.{source_config(service)['table'].format(year=year)}"


def _pick(available: list[str], candidates: list[str]) -> str | None:
    """Kolom pertama dari `candidates` yang ada di `available` (tidak peka huruf besar/kecil)."""
    lower = {c.lower(): c for c in available}
    for cand in candidates:
        if cand.lower() in lower:
            return lower[cand.lower()]
    return None


def build_query(table: str, columns: list[str], pickup_col: str, month: str,
                has_file_month: bool, max_rows: int | None) -> str:
    """Bangun SQL ekstraksi satu bulan. Dipisah supaya bisa di-unit-test tanpa BigQuery.

    Parameter:
        table          : nama lengkap tabel BigQuery
        columns        : kolom yang diambil
        pickup_col     : kolom waktu pickup (dipakai kalau tidak ada data_file_year/month)
        month          : 'YYYY-MM'
        has_file_month : True kalau tabel punya kolom data_file_year & data_file_month
        max_rows       : jumlah sampel untuk development (None = semua baris)

    Sampel (max_rows) diambil ACAK TAPI DETERMINISTIK: baris diurutkan menurut hash
    isi barisnya lalu diambil N teratas. Kalau hanya "LIMIT N", BigQuery mengembalikan
    potongan data yang berdekatan (mis. didominasi trip bandara atau tanggal tertentu),
    jadi angka dashboard tidak mewakili sebulan penuh. Hash membuat sampel tersebar
    merata, dan hasilnya selalu sama setiap dijalankan ulang (idempotent).
    Biaya BigQuery tidak berubah: yang ditagih adalah kolom yang dibaca, bukan LIMIT.
    """
    year, mon = map(int, month.split("-"))
    start, end = month_bounds(month)
    select = ",\n  ".join(f"t.`{c}`" for c in columns)
    if has_file_month:
        where = f"t.data_file_year = {year} AND t.data_file_month = {mon}"
    else:
        where = f"DATE(t.`{pickup_col}`) >= DATE '{start}' AND DATE(t.`{pickup_col}`) < DATE '{end}'"
    sql = f"SELECT\n  {select}\nFROM `{table}` AS t\nWHERE {where}"
    if max_rows:
        sql += f"\nORDER BY FARM_FINGERPRINT(TO_JSON_STRING(t))\nLIMIT {int(max_rows)}"
    return sql


def extract_month(service: str, month: str, local_path: str, max_rows: int | None = None) -> int:
    """Ekstrak satu bulan dari BigQuery ke file Parquet lokal.

    Parameter:
        service    : 'yellow' / 'green' / 'fhv'
        month      : 'YYYY-MM'
        local_path : path file Parquet tujuan (di folder sementara)
        max_rows   : batasi jumlah baris (env MAX_ROWS), None = semua
    Return: jumlah baris yang ditulis.
    """
    client = _client()
    tid = table_id(service, month)
    table = client.get_table(tid)
    log.info("Tabel %s: %s baris total, partisi=%s", tid, table.num_rows, table.time_partitioning)

    columns = [f.name for f in table.schema if f.field_type not in _SKIP_TYPES]
    names_lower = {c.lower() for c in columns}
    has_file_month = {"data_file_year", "data_file_month"} <= names_lower

    pickup_col = _pick(columns, column_spec(service)["pickup_datetime"]["candidates"])
    if not has_file_month and not pickup_col:
        raise RuntimeError(f"Tidak menemukan kolom pickup di {tid}. Kolom: {columns}")

    sql = build_query(tid, columns, pickup_col, month, has_file_month, max_rows)
    log.info("Query BigQuery:\n%s", sql)
    job = client.query(sql)
    rows = job.result(page_size=200_000)

    # BigQuery Storage API jauh lebih cepat dari REST untuk jutaan baris
    try:
        from google.cloud import bigquery_storage

        bqstorage = bigquery_storage.BigQueryReadClient()
    except Exception:  # noqa: BLE001 - fallback ke REST API
        log.warning("BigQuery Storage API tidak tersedia, memakai REST (lebih lambat)")
        bqstorage = None

    total = 0
    writer: pq.ParquetWriter | None = None
    try:
        for batch in rows.to_arrow_iterable(bqstorage_client=bqstorage):
            tbl = pa.Table.from_batches([batch]) if isinstance(batch, pa.RecordBatch) else batch
            if writer is None:
                writer = pq.ParquetWriter(local_path, tbl.schema, compression="snappy")
            writer.write_table(tbl)
            total += tbl.num_rows
    finally:
        if writer is not None:
            writer.close()

    if writer is None:
        raise RuntimeError(f"Query untuk {service} {month} tidak mengembalikan data")
    log.info("Ekstrak %s %s selesai: %s baris, %.2f GB diproses BigQuery",
             service, month, total, (job.total_bytes_processed or 0) / 1e9)
    return total


def extract_zone_lookup(local_path: str) -> int:
    """Ambil tabel zona (location_id, zone, borough) dari BigQuery ke Parquet lokal.
    Kolom geometri sengaja tidak diambil. Return: jumlah baris (±265 zona)."""
    client = _client()
    cfg = load_config()["bigquery"]
    tid = f"{cfg['dataset']}.{cfg['zone_table']}"
    table = client.get_table(tid)
    cols = [f.name for f in table.schema]
    zid = _pick(cols, ["zone_id", "LocationID", "location_id"])
    zname = _pick(cols, ["zone_name", "zone", "Zone"])
    boro = _pick(cols, ["borough", "Borough"])
    if not (zid and zname and boro):
        raise RuntimeError(f"Kolom zona tidak lengkap di {tid}: {cols}")
    sql = (f"SELECT CAST(`{zid}` AS INT64) AS location_id, `{zname}` AS zone, "
           f"`{boro}` AS borough FROM `{tid}`")
    arrow = client.query(sql).result().to_arrow()
    pq.write_table(arrow, local_path)
    return arrow.num_rows


def list_tables() -> list[str]:
    """Daftar tabel di dataset (untuk perintah `inspect-source`)."""
    client = _client()
    return sorted(t.table_id for t in client.list_tables(load_config()["bigquery"]["dataset"]))


def describe_table(service: str, month: str) -> list[tuple[str, str]]:
    """Daftar (nama_kolom, tipe_BigQuery) tabel sumber. Untuk mencocokkan dengan `candidates` di config."""
    client = _client()
    return [(f.name, f.field_type) for f in client.get_table(table_id(service, month)).schema]
