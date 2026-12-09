"""
FILE   : src/loading/facts/revenue_fact.py
FUNGSI : Membangun tabel fakta revenue_fact (Dashboard #2 Revenue).
DIPAKAI: src/loading/load_gold.py

Grain: 1 baris = 1 trip. Hanya yellow, green, hvfhv.
FHV tidak punya kolom tarif sama sekali (keterbatasan sumber), jadi tidak masuk.

Komponen biaya taxi dan HV-FHV berbeda nama, jadi diseragamkan:
    fare_amount          taxi: fare_amount          | hvfhv: base_passenger_fare
    taxes_and_fees       taxi: extra+mta_tax+improvement_surcharge(+ehail_fee)
                         hvfhv: bcf+sales_tax
    tip_amount, tolls_amount, congestion_surcharge, airport_fee
    total_amount         taxi: total_amount (dari sumber) | hvfhv: dihitung
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import source_config
from src.loading.keys import AIRPORT_ZONES, NON_PLATFORM_KEY, date_key, or_unknown, platform_key, time_key

SERVICES = ("yellow", "green", "hvfhv")


def build(silver: DataFrame, service: str) -> DataFrame | None:
    """Ubah Silver cleansed menjadi baris-baris revenue_fact.

    Return: DataFrame komponen biaya yang sudah diseragamkan, atau None untuk
            FHV (tidak punya data tarif).
    """
    if service not in SERVICES:
        return None
    hv = service == "hvfhv"

    fare = F.col("base_passenger_fare") if hv else F.col("fare_amount")
    if hv:
        taxes = F.col("bcf") + F.col("sales_tax")
        tip, tolls = F.col("tips"), F.col("tolls")
    else:
        taxes = F.col("extra") + F.col("mta_tax") + F.col("improvement_surcharge")
        if service == "green":
            taxes = taxes + F.col("ehail_fee")
        tip, tolls = F.col("tip_amount"), F.col("tolls_amount")
    total = (fare + taxes + tip + tolls + F.col("congestion_surcharge") + F.col("airport_fee")) if hv \
        else F.col("total_amount")
    distance = F.col("trip_miles") if hv else F.col("trip_distance")

    is_airport = (F.col("airport_fee") > 0) | F.col("pu_location_id").isin(*AIRPORT_ZONES) \
        | F.col("do_location_id").isin(*AIRPORT_ZONES)

    return silver.select(
        "trip_id",
        F.lit(source_config(service)["service_type_key"]).cast("int").alias("service_type_key"),
        (platform_key("hvfhs_license_num") if hv else F.lit(NON_PLATFORM_KEY)).cast("int").alias("platform_key"),
        (F.lit(-1) if hv else or_unknown("payment_type")).cast("int").alias("payment_type_key"),
        date_key("pickup_datetime").alias("pickup_date_key"),
        time_key("pickup_datetime").alias("pickup_time_key"),
        or_unknown("pu_location_id").alias("pu_zone_key"),
        or_unknown("do_location_id").alias("do_zone_key"),
        F.coalesce(is_airport, F.lit(False)).alias("is_airport_trip"),
        distance.cast("double").alias("trip_distance_miles"),
        fare.cast("double").alias("fare_amount"),
        taxes.cast("double").alias("taxes_and_fees"),
        tip.cast("double").alias("tip_amount"),
        tolls.cast("double").alias("tolls_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
        F.col("airport_fee").cast("double").alias("airport_fee"),
        F.round(total, 2).cast("double").alias("total_amount"),
        F.lit(service).alias("service_type"),
        "load_month",
    )
