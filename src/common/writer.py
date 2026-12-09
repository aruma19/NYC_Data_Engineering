"""
FILE   : src/common/writer.py
FUNGSI : Menulis DataFrame ke satu partisi Parquet secara idempotent.
DIPAKAI: silver_transform.py (cleansed & error), load_gold.py (facts)

mode("overwrite") + partitionOverwriteMode=dynamic hanya menimpa partisi
yang MUNCUL di DataFrame. Kalau DataFrame kosong (mis. run ulang tanpa
error sama sekali), partisi lama tidak akan tertimpa dan data basi tetap
ada. Karena itu partisi yang kosong dihapus secara eksplisit.
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame

from src.common.hdfs_utils import Hdfs

log = logging.getLogger(__name__)


def partition_path(base: str, partition: dict[str, str]) -> str:
    """Path folder partisi. Contoh: ('/gold/trip_fact', {'service_type': 'yellow', 'load_month': '2022-01'})
    -> '/gold/trip_fact/service_type=yellow/load_month=2022-01'."""
    return base.rstrip("/") + "".join(f"/{k}={v}" for k, v in partition.items())


def write_partition(df: DataFrame, base: str, partition: dict[str, str], row_count: int | None = None) -> int:
    """Tulis df ke `base`, menimpa HANYA partisi `partition`.

    `partition` contoh: {"service_type": "yellow", "load_month": "2022-01"}.
    Kolom-kolom partisi harus ada di df dengan nilai yang sama.
    """
    spark = df.sparkSession
    count = df.count() if row_count is None else row_count
    if count == 0:
        Hdfs(spark).delete(partition_path(base, partition))
        log.info("Partisi kosong, dihapus: %s", partition_path(base, partition))
        return 0
    (df.write.mode("overwrite")
       .partitionBy(*partition.keys())
       .parquet(base))
    log.info("Tulis %s baris -> %s", count, partition_path(base, partition))
    return count
