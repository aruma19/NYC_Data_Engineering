"""Smoke test FHV, HV-FHV dan Green: seluruh rantai standardize -> rules -> facts."""
from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402

from src.loading.load_gold import build_facts  # noqa: E402
from src.transformation.rules import build_rules, classify, split  # noqa: E402
from src.transformation.standardize import standardize  # noqa: E402
from tests.test_spark_transformations import MONTH, ts  # noqa: E402

HVFHV_SCHEMA = (
    "hvfhs_license_num string, dispatching_base_num string, originating_base_num string, "
    "request_datetime timestamp, on_scene_datetime timestamp, pickup_datetime timestamp, "
    "dropoff_datetime timestamp, PULocationID long, DOLocationID long, trip_miles double, trip_time long, "
    "base_passenger_fare double, tolls double, bcf double, sales_tax double, congestion_surcharge double, "
    "airport_fee double, tips double, driver_pay double, shared_request_flag string, "
    "shared_match_flag string, wav_request_flag string"
)


def hv_row(**kw):
    base = dict(hvfhs_license_num="HV0005", dispatching_base_num="B03406", originating_base_num=None,
                request_datetime=ts(2022, 1, 5, 9, 0), on_scene_datetime=ts(2022, 1, 5, 9, 3),
                pickup_datetime=ts(2022, 1, 5, 9, 5), dropoff_datetime=ts(2022, 1, 5, 9, 35),
                PULocationID=132, DOLocationID=230, trip_miles=15.0, trip_time=1800,
                base_passenger_fare=40.0, tolls=0.0, bcf=1.2, sales_tax=3.5, congestion_surcharge=2.75,
                airport_fee=2.5, tips=5.0, driver_pay=30.0, shared_request_flag="N",
                shared_match_flag="N", wav_request_flag="N")
    base.update(kw)
    return Row(**base)


def _run(spark, df, service):
    std = standardize(df, service, MONTH)
    cleansed, error = split(classify(std, build_rules(service, MONTH)), "r")
    return std, cleansed, error


def test_hvfhv_end_to_end(spark):
    df = spark.createDataFrame([hv_row(), hv_row(driver_pay=-1.0), hv_row(base_passenger_fare=-3.0)], HVFHV_SCHEMA)
    std, cleansed, error = _run(spark, df, "hvfhv")
    assert cleansed.count() == 1 and error.count() == 2
    row = cleansed.first()
    assert row.originating_base_num == "B03406" and row.originating_base_imputed is True  # imputasi Lyft

    facts = build_facts(cleansed, "hvfhv", MONTH)
    assert set(facts) == {"trip_fact", "revenue_fact", "hvfhv_driver_payout_fact", "zone_supply_demand_fact"}
    payout = facts["hvfhv_driver_payout_fact"].first()
    assert payout.platform_key == 5 and payout.wait_time_sec == 300
    assert payout.driver_pay_to_fare_ratio == 0.75 and payout.driver_pay_per_hour == 60.0
    assert facts["revenue_fact"].first().total_amount == 54.95
    for df_ in facts.values():
        df_.collect()  # pastikan semua fact bisa dieksekusi


def test_fhv_allows_missing_locations(spark):
    schema = ("dispatching_base_num string, pickup_datetime timestamp, dropOff_datetime timestamp, "
              "PUlocationID double, DOlocationID double, SR_Flag int, Affiliated_base_number string")
    rows = [("B00013", ts(2022, 1, 3, 10), ts(2022, 1, 3, 10, 30), None, None, None, "B00013"),
            ("B00014", ts(2022, 1, 3, 11), ts(2022, 1, 3, 10, 0), 10.0, 20.0, 1, None),   # dropoff < pickup
            (None, ts(2022, 1, 3, 12), None, 300.0, None, None, None)]                     # base null & lokasi salah
    _, cleansed, error = _run(spark, spark.createDataFrame(rows, schema), "fhv")
    assert cleansed.count() == 1 and error.count() == 2
    facts = build_facts(cleansed, "fhv", MONTH)
    assert set(facts) == {"trip_fact", "zone_supply_demand_fact"}
    assert facts["trip_fact"].first().pu_zone_key == -1


def test_green_trip_type(spark):
    schema = ("VendorID long, lpep_pickup_datetime timestamp, lpep_dropoff_datetime timestamp, "
              "RatecodeID double, PULocationID long, DOLocationID long, passenger_count double, "
              "trip_distance double, fare_amount double, extra double, mta_tax double, tip_amount double, "
              "tolls_amount double, ehail_fee double, improvement_surcharge double, total_amount double, "
              "payment_type double, trip_type double, congestion_surcharge double")
    rows = [(2, ts(2022, 1, 7, 18), ts(2022, 1, 7, 18, 15), 1.0, 74, 75, 1.0, 2.0, 9.0, 1.0, 0.5, 0.0, 0.0,
             None, 0.3, 10.8, 2.0, 2.0, 0.0)]
    _, cleansed, _ = _run(spark, spark.createDataFrame(rows, schema), "green")
    t = build_facts(cleansed, "green", MONTH)["trip_fact"].first()
    assert t.trip_type_key == 2 and t.vendor_key == 2 and t.payment_type_key == 2
