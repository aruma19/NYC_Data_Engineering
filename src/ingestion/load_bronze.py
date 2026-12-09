"""
FILE   : src/ingestion/load_bronze.py
FUNGSI : STEP 2 - BRONZE. Salin file STG ke Bronze, dipartisi per loading month,
         lalu catat source_count di control table.
DIPAKAI: src/main.py perintah `bronze` <- task Airflow `load_bronze`.

Bronze = salinan MENTAH yang tidak pernah diubah isinya. Kalau nanti ada
bug di transformasi, kita selalu bisa memproses ulang dari Bronze tanpa
menarik data dari sumber lagi.

Layout: /nyc/bronze/yellow/load_month=2022-01/yellow_tripdata_2022-01.parquet
"""
from __future__ import annotations

import logging

from src.audit import control_table
from src.common.config import bronze_dir, stg_file
from src.common.hdfs_utils import Hdfs
from src.common.spark_session import get_spark

log = logging.getLogger(__name__)


def run(service: str, month: str, run_id: str | None = None) -> int:
    """Jalankan step bronze.

    Parameter:
        service, month : sumber & bulan yang diproses
        run_id         : run_id Airflow; kalau diisi, source_count disimpan ke control table
    Return: jumlah baris di Bronze (= source_count, dasar rekonsiliasi).
    Raise FileNotFoundError kalau file STG belum ada.
    """
    spark = get_spark(f"bronze_{service}_{month}")
    hdfs = Hdfs(spark)

    src = stg_file(service, month)
    if not hdfs.exists(src):
        raise FileNotFoundError(f"File STG tidak ada: {src}. Jalankan step extract dulu.")

    target_dir = bronze_dir(service, month)
    # Copy ke folder tmp lalu rename: idempotent dan atomic
    tmp_dir = target_dir + "._tmp"
    hdfs.delete(tmp_dir)
    hdfs.copy_atomic(src, f"{tmp_dir}/{service}_tripdata_{month}.parquet")
    hdfs.replace(tmp_dir, target_dir)

    # Hitung baris dari metadata Parquet (cepat, tidak scan data)
    source_count = spark.read.parquet(target_dir).count()
    log.info("Bronze %s %s: %s baris", service, month, source_count)
    if run_id:
        control_table.update_counts(service, run_id, source_count=source_count)
    return source_count
