"""Fixture pytest.

Test dibagi dua:
- test logika murni (tanpa Spark): jalan di mana saja, cukup `pip install pyyaml pytest`;
- test Spark: butuh pyspark + Java, otomatis di-skip kalau tidak tersedia.
  Cara paling mudah menjalankan semuanya: di dalam container Airflow
      docker compose exec airflow-scheduler pytest /opt/project/tests -v
"""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not shutil.which("java"):
        pytest.skip("Java tidak tersedia, test Spark di-skip")
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[1]").appName("tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()
