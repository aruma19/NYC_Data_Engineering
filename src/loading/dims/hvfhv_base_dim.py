"""
FILE   : src/loading/dims/hvfhv_base_dim.py
FUNGSI : Memperbarui hvfhv_base_dim: daftar base (perusahaan dispatch) HV-FHV
         yang pernah muncul di data.
DIPAKAI: src/loading/load_gold.py (setiap run hvfhv)

Berbeda dengan dim statis, dim ini TUMBUH setiap bulan. Cara update yang
aman (idempotent):
    lama (kalau ada)  UNION  base baru bulan ini  -> distinct
    -> tulis ke folder tmp -> ganti folder lama (rename)
Data lama dibaca penuh ke memori dulu (kecil, ratusan baris) supaya tidak
membaca & menimpa folder yang sama di waktu bersamaan.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import gold_dim_dir
from src.common.hdfs_utils import Hdfs
from src.loading.keys import PLATFORMS


def new_bases(silver: DataFrame) -> DataFrame:
    """Base unik bulan ini (dari dispatching & originating base) + platform-nya (Uber/Lyft/...)."""
    disp = silver.select(F.col("dispatching_base_num").alias("base_num"), "hvfhs_license_num")
    orig = silver.select(F.col("originating_base_num").alias("base_num"), "hvfhs_license_num")
    names = F.create_map(*[x for lic, (_, name) in PLATFORMS.items() for x in (F.lit(lic), F.lit(name))])
    return (disp.unionByName(orig).where(F.col("base_num").isNotNull())
            .groupBy("base_num").agg(F.max("hvfhs_license_num").alias("hvfhs_license_num"))
            .withColumn("platform_name", F.coalesce(names[F.col("hvfhs_license_num")], F.lit("Unknown"))))


def upsert(silver: DataFrame) -> int:
    """Gabungkan base lama + base baru, tulis ulang dim secara atomic. Return: jumlah base."""
    spark = silver.sparkSession
    hdfs = Hdfs(spark)
    path = gold_dim_dir("hvfhv_base_dim")
    incoming = new_bases(silver)

    if hdfs.exists(path):
        existing_rows = spark.read.parquet(path).collect()  # kecil, materialisasi di driver
        existing = spark.createDataFrame(existing_rows, incoming.schema) if existing_rows else None
    else:
        existing = None
    merged = incoming if existing is None else existing.unionByName(incoming)
    merged = merged.groupBy("base_num").agg(F.max("hvfhs_license_num").alias("hvfhs_license_num"),
                                            F.max("platform_name").alias("platform_name"))

    tmp = path + "._tmp"
    hdfs.delete(tmp)
    merged.coalesce(1).write.mode("overwrite").parquet(tmp)
    hdfs.replace(tmp, path)
    return spark.read.parquet(path).count()
