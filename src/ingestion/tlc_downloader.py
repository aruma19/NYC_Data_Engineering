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
        max_rows   : kalau diisi, file dijadikan sampel N baris yang tersebar merata
                     (mode development)
    Return: jumlah baris di file.
    """
    url = source_config(service)["url"].format(month=month)
    _download(url, local_path)
    pf = pq.ParquetFile(local_path)
    total = pf.metadata.num_rows
    if max_rows and total > max_rows:
        sampled = local_path + ".sample"
        total = _systematic_sample(pf, total, max_rows, sampled)
        os.replace(sampled, local_path)
    log.info("File %s: %s baris", local_path, total)
    return total


def sample_indices(total: int, n: int) -> list[int]:
    """Nomor baris untuk sampel sistematis: n baris berjarak sama dari 0..total-1.

    File TLC terurut menurut waktu, jadi mengambil "N baris pertama" hanya berisi
    hari-hari awal bulan. Dengan jarak yang sama (setiap total/n baris), sampel
    mencakup seluruh bulan, dan hasilnya selalu sama (deterministik).
    """
    if n >= total:
        return list(range(total))
    return [i * total // n for i in range(n)]


def _systematic_sample(pf: pq.ParquetFile, total: int, n: int, out_path: str) -> int:
    """Tulis sampel sistematis n baris dari `pf` ke `out_path`, dibaca per batch supaya hemat RAM.
    Return: jumlah baris yang ditulis."""
    wanted = sample_indices(total, n)
    pos, offset, written = 0, 0, 0
    writer: pq.ParquetWriter | None = None
    try:
        for batch in pf.iter_batches(batch_size=500_000):
            end = offset + batch.num_rows
            local = []
            while pos < len(wanted) and wanted[pos] < end:
                local.append(wanted[pos] - offset)
                pos += 1
            if local:
                part = pa.Table.from_batches([batch.take(pa.array(local))])
                if writer is None:
                    writer = pq.ParquetWriter(out_path, part.schema, compression="snappy")
                writer.write_table(part)
                written += part.num_rows
            offset = end
            if pos >= len(wanted):
                break
    finally:
        if writer is not None:
            writer.close()
    return written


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
