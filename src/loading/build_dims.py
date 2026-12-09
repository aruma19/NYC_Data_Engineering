"""
FILE   : src/loading/build_dims.py
FUNGSI : Membangun semua dimensi statis Gold (date, time, zone, service_type,
         vendor, payment_type, rate_code, trip_type, platform) dan menulisnya ke HDFS.
DIPAKAI: src/main.py perintah `dims` <- DAG Airflow `nyc_gold_dimensions`
         (jalankan SEKALI sebelum DAG per sumber).

Setiap dim ditulis ke folder tmp lalu di-rename -> idempotent dan atomic.
"""
from __future__ import annotations

import logging

from src.common.config import gold_dim_dir
from src.common.hdfs_utils import Hdfs
from src.common.spark_session import get_spark
from src.loading.dims import date_time_dims, static_dims, zone_dim

log = logging.getLogger(__name__)


def run() -> dict[str, int]:
    """Bangun & tulis setiap dimensi ke /nyc/gold/dims/<nama>/. Return: {nama_dim: jumlah_baris}."""
    spark = get_spark("gold_dims")
    hdfs = Hdfs(spark)
    builders = {
        "date_dim": date_time_dims.date_dim,
        "time_dim": date_time_dims.time_dim,
        "service_type_dim": static_dims.service_type_dim,
        "vendor_dim": static_dims.vendor_dim,
        "payment_type_dim": static_dims.payment_type_dim,
        "rate_code_dim": static_dims.rate_code_dim,
        "trip_type_dim": static_dims.trip_type_dim,
        "platform_dim": static_dims.platform_dim,
        "zone_dim": zone_dim.zone_dim,
    }
    counts = {}
    for name, build in builders.items():
        df = build(spark)
        target = gold_dim_dir(name)
        tmp = target + "._tmp"
        hdfs.delete(tmp)
        df.coalesce(1).write.mode("overwrite").parquet(tmp)
        hdfs.replace(tmp, target)
        counts[name] = spark.read.parquet(target).count()
        log.info("Dim %s: %s baris", name, counts[name])
    return counts
