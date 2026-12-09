"""
FILE   : src/loading/facts/zone_fact.py
FUNGSI : Membangun tabel fakta zone_supply_demand_fact
         (Dashboard #4 Fleet Idle / Supply-Demand Imbalance).
DIPAKAI: src/loading/load_gold.py

Grain: Zone x Service Type x Tanggal x Jam.

Data TLC tidak punya ID driver/kendaraan, jadi "waktu idle driver" tidak
bisa dihitung langsung. Sebagai PROXY dipakai:
    pickup_count  = permintaan (orang naik di zona ini pada jam ini)
    dropoff_count = pasokan    (mobil yang baru kosong di zona ini)
    net_supply    = dropoff_count - pickup_count
net_supply besar positif -> banyak mobil kosong menumpuk (potensi idle).
net_supply negatif       -> kekurangan mobil (demand tidak terlayani).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import source_config
from src.loading.keys import date_key, or_unknown


def build(silver: DataFrame, service: str, month: str) -> DataFrame:
    """Hitung pickup & dropoff per zona x tanggal x jam.

    Caranya: setiap trip dipecah jadi 1 baris "pickup" (zona & jam naik) dan
    1 baris "dropoff" (zona & jam turun), digabung (union), lalu dijumlah
    per zona-tanggal-jam. net_supply = dropoff_count - pickup_count.
    """
    pickups = silver.select(
        or_unknown("pu_location_id").alias("zone_key"),
        date_key("pickup_datetime").alias("date_key"),
        F.hour("pickup_datetime").alias("hour_of_day"),
        F.lit(1).alias("pickup"), F.lit(0).alias("dropoff"),
    )
    dropoffs = silver.where(F.col("dropoff_datetime").isNotNull()).select(
        or_unknown("do_location_id").alias("zone_key"),
        date_key("dropoff_datetime").alias("date_key"),
        F.hour("dropoff_datetime").alias("hour_of_day"),
        F.lit(0).alias("pickup"), F.lit(1).alias("dropoff"),
    )
    return (
        pickups.unionByName(dropoffs)
        .groupBy("zone_key", "date_key", "hour_of_day")
        .agg(F.sum("pickup").cast("long").alias("pickup_count"),
             F.sum("dropoff").cast("long").alias("dropoff_count"))
        .withColumn("net_supply", F.col("dropoff_count") - F.col("pickup_count"))
        .withColumn("service_type_key", F.lit(source_config(service)["service_type_key"]).cast("int"))
        .withColumn("service_type", F.lit(service))
        .withColumn("load_month", F.lit(month))
        .select("zone_key", "service_type_key", "date_key", "hour_of_day",
                "pickup_count", "dropoff_count", "net_supply", "service_type", "load_month")
    )
