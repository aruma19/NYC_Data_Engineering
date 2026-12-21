"""
FILE   : src/common/config.py
FUNGSI : Membaca config/pipeline_config.yaml dan menyediakan helper path HDFS.
DIPAKAI: hampir semua modul di src/.

Semua modul mengambil konfigurasi lewat load_config() supaya tidak ada
nilai yang di-hardcode di banyak tempat. Layout folder data lake (STG,
Bronze, Silver, Gold) juga HANYA didefinisikan di file ini.
"""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = Path(os.environ.get("PIPELINE_CONFIG", PROJECT_ROOT / "config" / "pipeline_config.yaml"))

SERVICES = ("yellow", "green", "fhv", "hvfhv")


@lru_cache(maxsize=1)
def load_config() -> dict[str, Any]:
    """Baca file YAML konfigurasi (sekali saja, lalu di-cache).

    Env HDFS_URI boleh meng-override alamat HDFS (mis. untuk testing).
    Return: dict berisi seluruh isi pipeline_config.yaml.
    """
    with open(CONFIG_PATH, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if os.environ.get("HDFS_URI"):
        cfg["hdfs"]["uri"] = os.environ["HDFS_URI"]
    return cfg


def source_config(service: str) -> dict[str, Any]:
    """Konfigurasi satu sumber data (bagian `sources.<service>` di YAML).

    Contoh: source_config("yellow")["start_month"] -> "2022-01"
    Raise ValueError kalau nama service tidak dikenal.
    """
    if service not in SERVICES:
        raise ValueError(f"Service tidak dikenal: {service}. Pilihan: {SERVICES}")
    return load_config()["sources"][service]


def column_spec(service: str) -> dict[str, dict[str, Any]]:
    """Definisi kolom kanonik satu service (bagian `columns.<service>` di YAML).

    Return: {nama_kolom: {"type": ..., "candidates": [...], "required": bool, "fill_zero": bool}}
    """
    return load_config()["columns"][service]


def rules_config() -> dict[str, Any]:
    """Batas-batas aturan bisnis (bagian `rules` di YAML), mis. max_trip_distance."""
    return load_config()["rules"]


# ---------------------------------------------------------------------------
# Path di HDFS. Satu-satunya tempat yang tahu layout folder data lake.
# ---------------------------------------------------------------------------
def _hdfs(path: str) -> str:
    """Gabungkan alamat NameNode dengan path, mis. '/nyc/stg' -> 'hdfs://namenode:9000/nyc/stg'."""
    return load_config()["hdfs"]["uri"].rstrip("/") + path


def stg_file(service: str, month: str) -> str:
    """Path file STG: /nyc/stg/<service>/<service>_tripdata_<YYYY-MM>.parquet (1 file per bulan)."""
    root = load_config()["hdfs"]["stg_root"]
    return _hdfs(f"{root}/{service}/{service}_tripdata_{month}.parquet")
printf("")

def bronze_dir(service: str, month: str | None = None) -> str:
    """Folder Bronze: /nyc/bronze/<service>[/load_month=<YYYY-MM>].

    Tanpa `month` -> folder induk; dengan `month` -> folder partisi bulan itu.
    """
    root = load_config()["hdfs"]["bronze_root"]
    base = f"{root}/{service}"
    return _hdfs(base if month is None else f"{base}/load_month={month}")


def silver_dir(service: str, kind: str) -> str:
    """Folder Silver: /nyc/silver/<service>/<kind>.

    kind = 'cleansed' (data bersih) atau 'error' (quarantine). Partisi
    load_month=... ada di bawahnya (dibuat otomatis oleh Spark partitionBy).
    """
    if kind not in ("cleansed", "error"):
        raise ValueError(kind)
    root = load_config()["hdfs"]["silver_root"]
    return _hdfs(f"{root}/{service}/{kind}")


def gold_fact_dir(fact: str) -> str:
    """Folder tabel fakta Gold: /nyc/gold/facts/<fact> (mis. trip_fact)."""
    return _hdfs(f"{load_config()['hdfs']['gold_root']}/facts/{fact}")


def gold_dim_dir(dim: str) -> str:
    """Folder tabel dimensi Gold: /nyc/gold/dims/<dim> (mis. zone_dim)."""
    return _hdfs(f"{load_config()['hdfs']['gold_root']}/dims/{dim}")
