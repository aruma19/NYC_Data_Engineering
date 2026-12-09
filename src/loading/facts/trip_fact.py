"""
FILE   : src/loading/facts/trip_fact.py
FUNGSI : Membangun tabel fakta trip_fact (Dashboard #1 Trip Analysis).
DIPAKAI: src/loading/load_gold.py

Grain: 1 baris = 1 trip, dari keempat sumber (yellow, green, fhv, hvfhv).
Kolom yang tidak ada di sumber tertentu diisi -1 (key) atau NULL (ukuran).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import source_config
from src.loading.keys import NON_PLATFORM_KEY, date_key, or_unknown, platform_key, time_key

STREET_HAIL, DISPATCH = 1, 2


def build(silver: DataFrame, service: str) -> DataFrame:
    """Ubah Silver cleansed satu service menjadi baris-baris trip_fact.

    Parameter: silver = DataFrame Silver cleansed (sudah difilter ke satu bulan),
               service = 'yellow' / 'green' / 'fhv' / 'hvfhv'
    Return: DataFrame dengan kolom key dimensi, ukuran (jarak, durasi, kecepatan),
            dan kolom partisi service_type, load_month.
    """
    s = silver
    duration_min = (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60.0
    is_taxi = service in ("yellow", "green")

    distance = F.col("trip_miles") if service == "hvfhv" else (
        F.col("trip_distance") if is_taxi else F.lit(None).cast("double"))

    if service == "green":
        trip_type = or_unknown("trip_type")
    elif service == "yellow":
        trip_type = F.lit(STREET_HAIL)
    else:
        trip_type = F.lit(DISPATCH)

    if service == "hvfhv":
        shared = F.col("shared_match_flag") == "Y"
    elif service == "fhv":
        shared = F.col("sr_flag") == 1
    else:
        shared = F.lit(False)

    return s.select(
        "trip_id",
        F.lit(source_config(service)["service_type_key"]).cast("int").alias("service_type_key"),
        (or_unknown("vendor_id") if is_taxi else F.lit(-1)).cast("int").alias("vendor_key"),
        (platform_key("hvfhs_license_num") if service == "hvfhv"
         else F.lit(NON_PLATFORM_KEY)).cast("int").alias("platform_key"),
        (F.col("dispatching_base_num") if service in ("fhv", "hvfhv")
         else F.lit(None).cast("string")).alias("dispatching_base_num"),
        date_key("pickup_datetime").alias("pickup_date_key"),
        time_key("pickup_datetime").alias("pickup_time_key"),
        date_key("dropoff_datetime").alias("dropoff_date_key"),
        time_key("dropoff_datetime").alias("dropoff_time_key"),
        or_unknown("pu_location_id").alias("pu_zone_key"),
        or_unknown("do_location_id").alias("do_zone_key"),
        (or_unknown("rate_code_id") if is_taxi else F.lit(-1)).cast("int").alias("rate_code_key"),
        (or_unknown("payment_type") if is_taxi else F.lit(-1)).cast("int").alias("payment_type_key"),
        trip_type.cast("int").alias("trip_type_key"),
        "pickup_datetime",
        "dropoff_datetime",
        (F.col("passenger_count") if is_taxi else F.lit(None)).cast("int").alias("passenger_count"),
        distance.cast("double").alias("trip_distance_miles"),
        F.round(duration_min, 2).alias("trip_duration_min"),
        F.round(distance / (duration_min / 60.0), 2).alias("avg_speed_mph"),
        F.coalesce(shared, F.lit(False)).alias("is_shared_ride"),
        F.lit(service).alias("service_type"),
        "load_month",
    )
