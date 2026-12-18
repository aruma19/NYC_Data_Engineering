"""
FILE   : src/common/spark_session.py
FUNGSI : Membuat SparkSession (koneksi ke mesin Spark) yang dipakai semua step.
DIPAKAI: semua step yang mengolah data (bronze, schema-check, silver, gx, gold, register).

Konfigurasi penting untuk IDEMPOTENCY ada di sini:
- partitionOverwriteMode=dynamic : mode("overwrite") hanya menimpa partisi
  yang ada di DataFrame yang ditulis (mis. load_month=2022-01), partisi
  bulan lain tidak tersentuh.
- fileoutputcommitter.algorithm.version=1 : file baru "di-commit" (dipindah
  ke lokasi final) setelah SEMUA task selesai, jadi tidak ada partial write
  yang terlihat kalau job mati di tengah jalan.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from src.common.config import load_config


def get_spark(app_name: str, hive: bool = False) -> SparkSession:
    """Buat (atau ambil yang sudah ada) SparkSession.

    Parameter:
        app_name : nama aplikasi Spark (muncul di log / Spark UI)
        hive     : True kalau butuh akses Hive Metastore (hanya step register & dims)
    Env yang dibaca: SPARK_MASTER (default local[*]), SPARK_DRIVER_MEMORY (default 4g),
                     SPARK_SHUFFLE_PARTITIONS (default 16).
    """
    cfg = load_config()
    if hive:
        # Setting Hive (catalogImplementation, warehouse.dir) adalah konfigurasi
        # STATIS: tidak berlaku kalau session tanpa Hive sudah terlanjur dibuat di
        # proses yang sama (mis. perintah `dims`: build_dims lalu register_dims).
        # Tanpa ini warehouse jatuh ke folder lokal ./spark-warehouse dan
        # CREATE DATABASE gagal. Jadi session lama dihentikan dulu.
        active = SparkSession.getActiveSession()
        if active is not None and active.conf.get("spark.sql.catalogImplementation", "in-memory") != "hive":
            active.stop()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.hadoop.fs.defaultFS", cfg["hdfs"]["uri"])
        # Warehouse selalu di HDFS, tidak pernah di folder project (/mnt/e, NTFS)
        .config("spark.sql.warehouse.dir", cfg["hdfs"]["uri"] + "/user/hive/warehouse")
        # Datanode diakses lewat hostname docker, bukan IP internal
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if hive:
        builder = (
            builder.config("spark.sql.catalogImplementation", "hive")
            .config("spark.hadoop.hive.metastore.uris", cfg["hive"]["metastore_uri"])
            .enableHiveSupport()
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
