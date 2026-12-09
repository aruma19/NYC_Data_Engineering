"""
FILE   : src/transformation/silver_transform.py
FUNGSI : STEP 4 - SILVER. Bronze -> data bersih (cleansed) + quarantine (error).
DIPAKAI: src/main.py perintah `silver` <- task Airflow `silver_transform`.

    Bronze (mentah)
        -> standardize()   nama & tipe kolom seragam, trip_id deterministik
        -> classify()      cek semua aturan bisnis per baris
        -> split()         cleansed / error
    Silver:
        /nyc/silver/<service>/cleansed/load_month=YYYY-MM/
        /nyc/silver/<service>/error/load_month=YYYY-MM/     (+ failed_rules, processing_ts, run_id)

Tidak ada baris yang hilang: source_count = cleansed_count + error_count
(dicek lagi saat mark_success).
"""
from __future__ import annotations

import logging

from pyspark import StorageLevel

from src.audit import control_table
from src.common.config import bronze_dir, silver_dir
from src.common.spark_session import get_spark
from src.common.writer import write_partition
from src.transformation.rules import build_rules, classify, rule_counts, split
from src.transformation.standardize import standardize

log = logging.getLogger(__name__)


def run(service: str, month: str, run_id: str) -> dict[str, int]:
    """Jalankan step silver untuk satu service & bulan.

    Langkah: baca Bronze -> standardize -> classify (cek aturan) -> tulis partisi
    cleansed & error -> simpan cleansed_count, error_count dan ringkasan per
    aturan ke control table.
    Return: {"cleansed_count": .., "error_count": .., <nama_aturan>: jumlah, ...}
    """
    spark = get_spark(f"silver_{service}_{month}")
    raw = spark.read.parquet(bronze_dir(service, month))
    std = standardize(raw, service, month)
    classified = classify(std, build_rules(service, month))
    # Disimpan di memori/disk karena dipakai beberapa kali (count, tulis cleansed, tulis error)
    classified.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        counts_by_rule = rule_counts(classified)
        cleansed, error = split(classified, run_id)
        cleansed_count = cleansed.count()
        error_count = error.count()

        part = {"load_month": month}
        write_partition(cleansed, silver_dir(service, "cleansed"), part, cleansed_count)
        write_partition(error, silver_dir(service, "error"), part, error_count)
    finally:
        classified.unpersist()

    log.info("Silver %s %s: cleansed=%s error=%s rules=%s",
             service, month, cleansed_count, error_count, counts_by_rule)
    control_table.update_counts(service, run_id, cleansed_count=cleansed_count, error_count=error_count)
    control_table.write_error_summary(service, run_id, counts_by_rule)
    return {"cleansed_count": cleansed_count, "error_count": error_count, **counts_by_rule}
