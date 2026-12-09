"""
FILE   : src/loading/load_gold.py
FUNGSI : STEP 6 - GOLD. Silver cleansed -> tabel fakta (star schema).
DIPAKAI: src/main.py perintah `gold` <- task Airflow `load_gold`.

Setiap fact ditulis ke partisi (service_type, load_month) miliknya sendiri,
jadi DAG yellow dan DAG green bisa jalan paralel tanpa saling menimpa.
"""
from __future__ import annotations

import logging

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common.config import gold_fact_dir, silver_dir
from src.common.spark_session import get_spark
from src.common.writer import write_partition
from src.loading.catalog import FACTS, FACTS_BY_SERVICE
from src.loading.dims import hvfhv_base_dim
from src.loading.facts import hvfhv_fact, revenue_fact, trip_fact, zone_fact

log = logging.getLogger(__name__)


def build_facts(silver, service: str, month: str) -> dict:
    """Bangun semua fact milik `service` (lihat FACTS_BY_SERVICE di catalog.py).

    Return: {nama_fact: DataFrame} — belum ditulis, hanya rencana Spark (lazy).
    """
    builders = {
        "trip_fact": lambda: trip_fact.build(silver, service),
        "revenue_fact": lambda: revenue_fact.build(silver, service),
        "hvfhv_driver_payout_fact": lambda: hvfhv_fact.build(silver, service),
        "zone_supply_demand_fact": lambda: zone_fact.build(silver, service, month),
    }
    return {name: builders[name]() for name in FACTS_BY_SERVICE[service]}


def run(service: str, month: str) -> dict[str, int]:
    """Jalankan step gold: baca Silver cleansed bulan ini, tulis setiap fact ke partisinya,
    dan (khusus hvfhv) perbarui hvfhv_base_dim. Return: {nama_tabel: jumlah_baris}."""
    spark = get_spark(f"gold_{service}_{month}")
    silver = spark.read.parquet(silver_dir(service, "cleansed")).where(F.col("load_month") == month)
    silver.persist(StorageLevel.MEMORY_AND_DISK)

    counts = {}
    try:
        for name, df in build_facts(silver, service, month).items():
            partition = {"service_type": service, "load_month": month}
            partition = {k: partition[k] for k in FACTS[name]}
            counts[name] = write_partition(df, gold_fact_dir(name), partition)
        if service == "hvfhv":
            counts["hvfhv_base_dim"] = hvfhv_base_dim.upsert(silver)
    finally:
        silver.unpersist()
    log.info("Gold %s %s: %s", service, month, counts)
    return counts
