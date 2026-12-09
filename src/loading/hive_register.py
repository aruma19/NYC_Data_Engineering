"""
FILE   : src/loading/hive_register.py
FUNGSI : STEP 7 - HIVE METASTORE. Mendaftarkan tabel & partisi Gold ke Hive
         supaya bisa di-query dengan SQL (HiveServer2 / Superset).
DIPAKAI: src/main.py perintah `register` <- task Airflow `register_hive_partitions`,
         dan perintah `dims` (register_dims).

Data di HDFS hanyalah file Parquet. Supaya bisa di-query dengan SQL oleh
Hive / Superset, Hive Metastore perlu tahu: nama tabel, kolom, format,
lokasi folder, dan DAFTAR PARTISI. Partisi baru tidak otomatis terlihat,
jadi setelah Gold sukses kita jalankan:
    ALTER TABLE ... ADD IF NOT EXISTS PARTITION (...) LOCATION '...'

Semua tabel dibuat sebagai EXTERNAL TABLE: kalau tabel di-DROP, file data
di HDFS tidak ikut terhapus.
"""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from src.common.config import gold_dim_dir, gold_fact_dir, load_config
from src.common.hdfs_utils import Hdfs
from src.common.spark_session import get_spark
from src.common.writer import partition_path
from src.loading.catalog import ALL_DIMS, FACTS, FACTS_BY_SERVICE

log = logging.getLogger(__name__)


def _columns_ddl(fields) -> str:
    """Daftar kolom untuk CREATE TABLE, mis. "`trip_id` string,\\n  `passenger_count` int"."""
    return ",\n  ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in fields)


def _existing_columns(spark: SparkSession, table: str) -> list[str] | None:
    """Nama kolom tabel Hive yang sudah terdaftar, atau None kalau tabel belum ada."""
    if not spark.catalog.tableExists(table):
        return None
    return [c.name for c in spark.catalog.listColumns(table)]


def ensure_table(spark: SparkSession, db: str, name: str, location: str, partition_cols: list[str]) -> None:
    """CREATE EXTERNAL TABLE kalau belum ada. Kalau kolom berubah, drop & create ulang
    (aman karena external: data tidak terhapus) lalu pulihkan semua partisi."""
    table = f"{db}.{name}"
    schema = spark.read.parquet(location).schema
    data_fields = [f for f in schema.fields if f.name not in partition_cols]
    part_fields = [f for f in schema.fields if f.name in partition_cols]
    part_fields.sort(key=lambda f: partition_cols.index(f.name))
    expected = [f.name for f in data_fields] + [f.name for f in part_fields]

    existing = _existing_columns(spark, table)
    if existing is not None and existing != expected:
        log.warning("Schema %s berubah (%s -> %s), tabel dibuat ulang", table, existing, expected)
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        existing = None

    if existing is None:
        ddl = f"CREATE EXTERNAL TABLE IF NOT EXISTS {table} (\n  {_columns_ddl(data_fields)}\n)"
        if partition_cols:
            # Partisi di path selalu string (mis. load_month=2022-01)
            ddl += "\nPARTITIONED BY (" + ", ".join(f"`{c}` string" for c in partition_cols) + ")"
        ddl += f"\nSTORED AS PARQUET\nLOCATION '{location}'"
        spark.sql(ddl)
        if partition_cols:
            spark.sql(f"ALTER TABLE {table} RECOVER PARTITIONS")  # = MSCK REPAIR TABLE
        log.info("Tabel %s dibuat", table)


def register_dims() -> None:
    """Buat database nyc_gold (kalau belum) dan daftarkan semua dimensi yang sudah ada di HDFS."""
    spark = get_spark("hive_register_dims", hive=True)
    hdfs = Hdfs(spark)
    db = load_config()["hive"]["database"]
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    for dim in ALL_DIMS:
        loc = gold_dim_dir(dim)
        if hdfs.exists(loc):
            ensure_table(spark, db, dim, loc, [])
            spark.sql(f"REFRESH TABLE {db}.{dim}")
        else:
            log.warning("Dim %s belum ada di HDFS, dilewati", dim)


def register_facts(service: str, month: str) -> list[str]:
    """Daftarkan partisi bulan ini untuk setiap fact milik `service`
    (ALTER TABLE ... ADD IF NOT EXISTS PARTITION). Return: daftar partisi yang didaftarkan."""
    spark = get_spark(f"hive_register_{service}_{month}", hive=True)
    hdfs = Hdfs(spark)
    db = load_config()["hive"]["database"]
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    registered = []
    for fact in FACTS_BY_SERVICE[service]:
        base = gold_fact_dir(fact)
        values = {"service_type": service, "load_month": month}
        part = {k: values[k] for k in FACTS[fact]}
        loc = partition_path(base, part)
        if not hdfs.exists(loc):
            log.warning("Partisi %s kosong/tidak ada, tidak didaftarkan", loc)
            continue
        ensure_table(spark, db, fact, base, FACTS[fact])
        spec = ", ".join(f"{k}='{v}'" for k, v in part.items())
        spark.sql(f"ALTER TABLE {db}.{fact} ADD IF NOT EXISTS PARTITION ({spec}) LOCATION '{loc}'")
        registered.append(f"{fact}({spec})")
    if service == "hvfhv" and hdfs.exists(gold_dim_dir("hvfhv_base_dim")):
        ensure_table(spark, db, "hvfhv_base_dim", gold_dim_dir("hvfhv_base_dim"), [])
    log.info("Partisi terdaftar di Hive: %s", registered)
    return registered
