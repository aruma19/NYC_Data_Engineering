"""
FILE   : src/loading/dims/zone_dim.py
FUNGSI : Membangun zone_dim: 265 zona taksi NYC (LocationID -> nama zona & borough).
DIPAKAI: src/loading/build_dims.py (DAG nyc_gold_dimensions)

Sumber utama: BigQuery `taxi_zone_geom`. Fallback: CSV resmi TLC.
"""
from __future__ import annotations

import logging
import os
import tempfile

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.loading.keys import AIRPORT_ZONES, UNKNOWN_KEY

log = logging.getLogger(__name__)


def _fetch_zone_parquet(local_path: str) -> None:
    """Simpan tabel zona ke Parquet lokal: coba BigQuery dulu, kalau gagal pakai CSV TLC."""
    try:
        from src.ingestion.bigquery_extractor import extract_zone_lookup

        n = extract_zone_lookup(local_path)
        log.info("Zona dari BigQuery: %s baris", n)
    except Exception as exc:  # noqa: BLE001 - fallback disengaja
        log.warning("Gagal ambil zona dari BigQuery (%s), pakai CSV TLC", exc)
        from src.ingestion.tlc_downloader import download_zone_lookup

        n = download_zone_lookup(local_path)
        log.info("Zona dari CSV TLC: %s baris", n)


def zone_dim(spark: SparkSession) -> DataFrame:
    """Return DataFrame zone_dim: zone_key, zone_name, borough, is_airport (+ baris -1 Unknown)."""
    tmp = tempfile.mkdtemp(prefix="zone_")
    local = os.path.join(tmp, "zones.parquet")
    _fetch_zone_parquet(local)
    # Baca lewat pandas -> Spark supaya tidak bergantung pada path lokal di executor
    import pandas as pd

    pdf = pd.read_parquet(local)
    zones = spark.createDataFrame(pdf).select(
        F.col("location_id").cast("int").alias("zone_key"),
        F.col("zone").cast("string").alias("zone_name"),
        F.col("borough").cast("string").alias("borough"),
    ).dropDuplicates(["zone_key"])
    unknown = spark.createDataFrame([(UNKNOWN_KEY, "Unknown", "Unknown")],
                                    "zone_key int, zone_name string, borough string")
    return zones.unionByName(unknown).withColumn("is_airport", F.col("zone_key").isin(*AIRPORT_ZONES))
