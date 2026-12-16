"""
FILE   : src/common/hdfs_utils.py
FUNGSI : Operasi file di HDFS (cek ada, hapus, upload, copy, rename) lewat
         Hadoop FileSystem API yang diakses melalui JVM milik Spark.
DIPAKAI: extract_to_stg.py, load_bronze.py, writer.py, build_dims.py,
         hvfhv_base_dim.py, hive_register.py

Kenapa tidak pakai `hdfs dfs -put` lewat subprocess seperti repo acuan?
Container Airflow jadi tidak perlu install Hadoop CLI: PySpark sudah
membawa Hadoop client.

Pola penting: TULIS KE TEMP -> RENAME.
`rename` di HDFS adalah operasi metadata di NameNode yang atomic, jadi
pembaca tidak pernah melihat file setengah jadi (bagian dari idempotency).
"""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession

log = logging.getLogger(__name__)


class Hdfs:
    """Pembungkus kecil Hadoop FileSystem. Contoh: Hdfs(spark).exists("hdfs://namenode:9000/nyc")."""

    def __init__(self, spark: SparkSession):
        """Ambil akses JVM dan konfigurasi Hadoop dari SparkSession yang sudah jalan."""
        jvm = spark.sparkContext._jvm
        self._jvm = jvm
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()
        self._Path = jvm.org.apache.hadoop.fs.Path

    def _fs(self, path: str):
        """Objek FileSystem yang sesuai skema path (hdfs:// atau file://)."""
        return self._Path(path).getFileSystem(self._conf)

    def exists(self, path: str) -> bool:
        """True kalau file/folder ada."""
        return self._fs(path).exists(self._Path(path))

    def delete(self, path: str) -> None:
        """Hapus file/folder (rekursif). Tidak error kalau tidak ada."""
        if self.exists(path):
            self._fs(path).delete(self._Path(path), True)

    def mkdirs(self, path: str) -> None:
        """Buat folder beserta induknya (seperti mkdir -p)."""
        self._fs(path).mkdirs(self._Path(path))

    def put_atomic(self, local_file: str, target: str) -> None:
        """Upload file lokal ke HDFS secara atomic: upload ke '<target>._tmp' lalu rename."""
        tmp = target + "._tmp"
        self.delete(tmp)
        parent = self._Path(target).getParent()
        self._fs(target).mkdirs(parent)
        self._fs(target).copyFromLocalFile(False, True, self._Path("file://" + local_file), self._Path(tmp))
        self.replace(tmp, target)
        log.info("Upload %s -> %s", local_file, target)
printf("")     
    def copy_atomic(self, src: str, target: str) -> None:
        """Copy file/folder di HDFS ke `target`, menimpa target secara atomic (via tmp + rename)."""
        tmp = target.rstrip("/") + "._tmp"
        self.delete(tmp)
        self._fs(tmp).mkdirs(self._Path(tmp).getParent())
        ok = self._jvm.org.apache.hadoop.fs.FileUtil.copy(
            self._fs(src), self._Path(src), self._fs(tmp), self._Path(tmp), False, True, self._conf
        )
        if not ok:
            raise RuntimeError(f"Copy HDFS gagal: {src} -> {tmp}")
        self.replace(tmp, target)
        log.info("Copy %s -> %s", src, target)

    def replace(self, tmp: str, target: str) -> None:
        """Ganti `target` dengan `tmp`: hapus target lama lalu rename tmp -> target."""
        self.delete(target)
        self._fs(target).mkdirs(self._Path(target).getParent())
        if not self._fs(target).rename(self._Path(tmp), self._Path(target)):
            raise RuntimeError(f"Rename HDFS gagal: {tmp} -> {target}")
