"""
FILE   : src/ingestion/tlc_downloader.py
FUNGSI : Download file Parquet resmi TLC (NYC Taxi & Limousine Commission).
DIPAKAI: extract_to_stg.py untuk sumber 'fhv' dan 'hvfhv' (source_type: tlc_parquet),
         zone_dim.py sebagai cadangan (fallback) tabel zona.

HV-FHV (Uber/Lyft) TIDAK tersedia di BigQuery public dataset, dan FHV di
BigQuery hanya sampai 2017, jadi kedua sumber ini diambil langsung dari
CloudFront TLC.
"""
from __future__ import annotations

import logging
import os

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from src.common.config import load_config, source_config

log = logging.getLogger(__name__)


def _download(url: str, local_path: str) -> None:
    """Download `url` ke `local_path` secara streaming (per 8 MB) supaya hemat RAM."""
    log.info("Download %s", url)
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(local_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                f.write(chunk)


def extract_month(service: str, month: str, local_path: str, max_rows: int | None = None) -> int:
    """Download file bulanan TLC ke `local_path`. Interface sama dengan bigquery_extractor.extract_month.

    Parameter:
        service    : 'fhv' / 'hvfhv'
        month      : 'YYYY-MM' (dipasang ke URL di config)
        local_path : path file Parquet tujuan
        max_rows   : kalau diisi, file dipotong jadi N baris pertama (mode development)
    Return: jumlah baris di file.
    """
    url = source_config(service)["url"].format(month=month)
    _download(url, local_path)
    pf = pq.ParquetFile(local_path)
    total = pf.metadata.num_rows
    if max_rows and total > max_rows:
        batches, taken = [], 0
        for batch in pf.iter_batches(batch_size=100_000):
            batches.append(batch.slice(0, max_rows - taken))
            taken += batches[-1].num_rows
            if taken >= max_rows:
                break
        trimmed = local_path + ".trim"
        pq.write_table(pa.Table.from_batches(batches), trimmed)
        os.replace(trimmed, local_path)
        total = taken
    log.info("File %s: %s baris", local_path, total)
    return total


def download_zone_lookup(local_path: str) -> int:
    """Cadangan tabel zona: download CSV resmi TLC lalu simpan sebagai Parquet
    dengan kolom (location_id, zone, borough). Return: jumlah baris."""
    import pyarrow.csv as pacsv

    csv_path = local_path + ".csv"
    _download(load_config()["zone_lookup_csv_url"], csv_path)
    t = pacsv.read_csv(csv_path)
    out = pa.table({
        "location_id": t.column("LocationID").cast(pa.int64()),
        "zone": t.column("Zone"),
        "borough": t.column("Borough"),
    })
    pq.write_table(out, local_path)
    return out.num_rows
