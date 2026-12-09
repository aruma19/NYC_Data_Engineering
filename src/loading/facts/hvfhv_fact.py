"""
FILE   : src/loading/facts/hvfhv_fact.py
FUNGSI : Membangun tabel fakta hvfhv_driver_payout_fact (Dashboard #3 Driver Payout Fairness).
DIPAKAI: src/loading/load_gold.py (hanya untuk service hvfhv)

Grain: 1 baris = 1 trip HV-FHV (Uber/Lyft/...).
Pertanyaan bisnis: berapa bagian dari uang penumpang yang diterima driver,
dan apakah adil dibanding jarak & waktu tempuh? Uber vs Lyft?
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.loading.keys import date_key, or_unknown, platform_key, time_key


def build(silver: DataFrame, service: str) -> DataFrame | None:
    """Ubah Silver cleansed HV-FHV menjadi baris payout driver.

    Kolom turunan: wait_time_sec (request -> pickup), rider_total_paid,
    driver_pay_to_fare_ratio, driver_pay_per_mile, driver_pay_per_hour.
    Return: DataFrame, atau None kalau service bukan hvfhv.
    """
    if service != "hvfhv":
        return None
    rider_total = (F.col("base_passenger_fare") + F.col("tolls") + F.col("bcf") + F.col("sales_tax")
                   + F.col("congestion_surcharge") + F.col("airport_fee") + F.col("tips"))
    hours = F.col("trip_time") / 3600.0

    return silver.select(
        "trip_id",
        platform_key("hvfhs_license_num").alias("platform_key"),
        "dispatching_base_num",
        "originating_base_num",
        "originating_base_imputed",
        date_key("pickup_datetime").alias("pickup_date_key"),
        time_key("pickup_datetime").alias("pickup_time_key"),
        or_unknown("pu_location_id").alias("pu_zone_key"),
        or_unknown("do_location_id").alias("do_zone_key"),
        (F.unix_timestamp("pickup_datetime") - F.unix_timestamp("request_datetime")).alias("wait_time_sec"),
        F.col("trip_miles").cast("double").alias("trip_miles"),
        F.col("trip_time").cast("long").alias("trip_time_sec"),
        F.col("base_passenger_fare").cast("double").alias("base_passenger_fare"),
        F.col("tips").cast("double").alias("tips"),
        F.round(rider_total, 2).cast("double").alias("rider_total_paid"),
        F.col("driver_pay").cast("double").alias("driver_pay"),
        F.round(F.col("driver_pay") / F.when(F.col("base_passenger_fare") > 0, F.col("base_passenger_fare")), 4)
        .alias("driver_pay_to_fare_ratio"),
        F.round(F.col("driver_pay") / F.when(F.col("trip_miles") > 0, F.col("trip_miles")), 2)
        .alias("driver_pay_per_mile"),
        F.round(F.col("driver_pay") / F.when(hours > 0, hours), 2).alias("driver_pay_per_hour"),
        (F.col("shared_match_flag") == "Y").alias("is_shared_ride"),
        (F.col("wav_request_flag") == "Y").alias("is_wav_request"),
        "load_month",
    )
