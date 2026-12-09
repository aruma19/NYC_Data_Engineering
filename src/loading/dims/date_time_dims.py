"""
FILE   : src/loading/dims/date_time_dims.py
FUNGSI : Membangun date_dim dan time_dim. Keduanya dibangkitkan (generated)
         dengan Spark, bukan diambil dari sumber data.
DIPAKAI: src/loading/build_dims.py (DAG nyc_gold_dimensions)
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def date_dim(spark: SparkSession, start: str = "2009-01-01", end: str = "2030-12-31") -> DataFrame:
    """Satu baris per tanggal dari `start` s/d `end`. date_key = yyyyMMdd.

    Atribut: tahun, kuartal, bulan, nama bulan, hari ke-, nama hari, minggu ke-, is_weekend.
    """
    d = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS full_date")
    dow = F.dayofweek("full_date")  # 1 = Minggu ... 7 = Sabtu
    return d.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.date_format("full_date", "yyyy-MM").alias("year_month"),
        F.dayofmonth("full_date").alias("day_of_month"),
        dow.alias("day_of_week"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.weekofyear("full_date").alias("week_of_year"),
        dow.isin(1, 7).alias("is_weekend"),
    )


def time_dim(spark: SparkSession) -> DataFrame:
    """Satu baris per menit (1440 baris). time_key = HHmm."""
    t = spark.range(0, 24 * 60).select((F.col("id") / 60).cast("int").alias("hour"),
                                       (F.col("id") % 60).cast("int").alias("minute"))
    h = F.col("hour")
    period = (F.when(h < 6, "Dini hari").when(h < 11, "Pagi").when(h < 15, "Siang")
              .when(h < 19, "Sore").otherwise("Malam"))
    return t.select(
        (h * 100 + F.col("minute")).cast("int").alias("time_key"),
        F.format_string("%02d:%02d", h, F.col("minute")).alias("time_label"),
        h.alias("hour"),
        "minute",
        period.alias("period_of_day"),
        (h.between(7, 9) | h.between(16, 19)).alias("is_rush_hour"),
    )
