"""
FILE   : src/ingestion/extract_to_stg.py
FUNGSI : STEP 1 - EXTRACT. Ambil data satu bulan dari sumber (BigQuery / TLC)
         lalu simpan ke lapisan STG di HDFS.
DIPAKAI: src/main.py perintah `extract` <- task Airflow `extract_to_stg`.

STG = "landing zone": file apa adanya dari sumber, satu file per bulan,
dengan nama seperti file asli TLC: /nyc/stg/yellow/yellow_tripdata_2022-01.parquet

Idempotent: menjalankan ulang untuk bulan yang sama akan menimpa file
yang sama (lewat tmp + rename), tidak menambah file baru.
"""
from __future__ import annotations

import logging
import os
import tempfile

from src.common.config import source_config, stg_file
from src.common.hdfs_utils import Hdfs
from src.common.spark_session import get_spark
from src.ingestion import bigquery_extractor, tlc_downloader

log = logging.getLogger(__name__)


def max_rows_from_env() -> int | None:
    """MAX_ROWS > 0 membatasi jumlah baris (untuk development di laptop)."""
    value = int(os.environ.get("MAX_ROWS", "0") or 0)
    return value if value > 0 else None


def run(service: str, month: str) -> int:
    """Jalankan step extract.

    1. Pilih extractor sesuai `source_type` di config (bigquery / tlc_parquet).
    2. Tulis hasilnya ke file Parquet di folder sementara lokal.
    3. Upload ke HDFS STG secara atomic (tmp + rename).
    Return: jumlah baris yang diekstrak.
    """
    src_type = source_config(service)["source_type"]
    extractor = {"bigquery": bigquery_extractor, "tlc_parquet": tlc_downloader}[src_type]

    with tempfile.TemporaryDirectory(prefix=f"stg_{service}_") as tmp:
        local = os.path.join(tmp, f"{service}_tripdata_{month}.parquet")
        rows = extractor.extract_month(service, month, local, max_rows=max_rows_from_env())

        spark = get_spark(f"extract_{service}_{month}")
        Hdfs(spark).put_atomic(local, stg_file(service, month))

    log.info("STG %s %s: %s baris -> %s", service, month, rows, stg_file(service, month))
    return rows
