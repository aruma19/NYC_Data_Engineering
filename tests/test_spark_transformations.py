"""Test transformasi Spark: standarisasi, aturan quarantine, dan fact."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402

from src.loading.facts import revenue_fact, trip_fact, zone_fact  # noqa: E402
from src.transformation.rules import build_rules, classify, rule_counts, split  # noqa: E402
from src.transformation.standardize import pick_column, standardize  # noqa: E402

MONTH = "2022-01"


def ts(*args):
    """Timestamp UTC eksplisit supaya hasil test tidak tergantung zona waktu laptop."""
    return datetime(*args, tzinfo=timezone.utc)


def yellow_row(**overrides):
    """Satu baris yellow taxi VALID dengan nama kolom gaya BigQuery."""
    base = dict(
        vendor_id="1", pickup_datetime=ts(2022, 1, 10, 8, 30), dropoff_datetime=ts(2022, 1, 10, 8, 50),
        passenger_count=1, trip_distance=3.2, rate_code="1", store_and_fwd_flag="n", payment_type="1",
        fare_amount=12.5, extra=0.5, mta_tax=0.5, tip_amount=2.0, tolls_amount=0.0, imp_surcharge=0.3,
        airport_fee=None, total_amount=15.8, pickup_location_id="132", dropoff_location_id="236",
    )
    base.update(overrides)
    return Row(**base)


YELLOW_SCHEMA = (
    "vendor_id string, pickup_datetime timestamp, dropoff_datetime timestamp, passenger_count int, "
    "trip_distance double, rate_code string, store_and_fwd_flag string, payment_type string, "
    "fare_amount double, extra double, mta_tax double, tip_amount double, tolls_amount double, "
    "imp_surcharge double, airport_fee double, total_amount double, pickup_location_id string, "
    "dropoff_location_id string"
)


def yellow_df(spark, rows):
    return spark.createDataFrame(rows, YELLOW_SCHEMA)


def test_pick_column_case_insensitive():
    assert pick_column(["VendorID", "x"], ["vendor_id", "vendorid"]) == "VendorID"
    assert pick_column(["x"], ["vendor_id"]) is None


def test_standardize_renames_and_casts(spark):
    df = standardize(yellow_df(spark, [yellow_row()]), "yellow", MONTH)
    row = df.first()
    assert row.pu_location_id == 132 and isinstance(row.pu_location_id, int)
    assert row.rate_code_id == 1
    assert row.airport_fee == 0.0            # fill_zero
    assert row.congestion_surcharge == 0.0   # kolom tidak ada di sumber -> 0
    assert row.store_and_fwd_flag == "N"
    assert row.load_month == MONTH and len(row.trip_id) == 64


def test_standardize_accepts_tlc_column_names(spark):
    tlc = Row(VendorID=2, tpep_pickup_datetime=ts(2022, 1, 1, 1), tpep_dropoff_datetime=ts(2022, 1, 1, 2),
              trip_distance=1.0, fare_amount=5.0, total_amount=6.0, PULocationID=1, DOLocationID=2)
    row = standardize(spark.createDataFrame([tlc]), "yellow", MONTH).first()
    assert row.vendor_id == 2 and row.pu_location_id == 1


def _classify(spark, rows):
    std = standardize(yellow_df(spark, rows), "yellow", MONTH)
    return classify(std, build_rules("yellow", MONTH))


def test_rules_route_bad_rows_to_quarantine(spark):
    rows = [
        yellow_row(),                                                   # valid
        yellow_row(dropoff_datetime=ts(2022, 1, 10, 8, 0)),      # dropoff sebelum pickup
        yellow_row(trip_distance=0.0, fare_amount=1.0),                # jarak 0
        yellow_row(total_amount=-5.0, fare_amount=2.0),                # total negatif
        yellow_row(passenger_count=0, fare_amount=3.0),                # passenger 0 (kosong boleh, 0 tidak)
        yellow_row(pickup_datetime=ts(2021, 12, 31, 23, 0),      # di luar bulan
                   dropoff_datetime=ts(2021, 12, 31, 23, 30)),
        yellow_row(pickup_location_id="999", fare_amount=4.0),         # lokasi tidak valid
    ]
    classified = _classify(spark, rows)
    cleansed, error = split(classified, "test_run")
    assert cleansed.count() == 1
    assert error.count() == 6
    counts = rule_counts(classified)
    for rule in ("dropoff_after_pickup", "trip_distance_valid", "total_amount_positive",
                 "passenger_count_valid", "pickup_in_load_month", "pu_location_valid"):
        assert counts.get(rule, 0) >= 1, rule
    err = error.first()
    assert err.run_id == "test_run" and err.failed_rules and err.processing_ts is not None


def test_empty_passenger_and_rate_code_are_allowed(spark):
    # ~19% trip Yellow 2022 tidak mengisi kedua kolom ini tapi datanya lengkap -> tetap bersih
    rows = [yellow_row(passenger_count=None, rate_code=None, payment_type="0"),
            yellow_row(passenger_count=None, rate_code=None, payment_type=None, fare_amount=8.0)]
    cleansed, error = split(_classify(spark, rows), "r")
    assert cleansed.count() == 2 and error.count() == 0
printf()

def test_exact_duplicates_keep_one_copy(spark):
    classified = _classify(spark, [yellow_row(), yellow_row(), yellow_row()])
    cleansed, error = split(classified, "r")
    assert cleansed.count() == 1
    assert error.count() == 2
    assert {r.failed_rules for r in error.collect()} == {"duplicate_record"}


def test_no_row_is_lost(spark):
    rows = [yellow_row(), yellow_row(trip_distance=0.0), yellow_row(), yellow_row(total_amount=0.0, tip_amount=9.0)]
    cleansed, error = split(_classify(spark, rows), "r")
    assert cleansed.count() + error.count() == len(rows)


def test_trip_and_revenue_fact_keys(spark):
    silver = standardize(yellow_df(spark, [yellow_row()]), "yellow", MONTH)
    t = trip_fact.build(silver, "yellow").first()
    assert t.pickup_date_key == 20220110 and t.pickup_time_key == 830
    assert t.service_type_key == 1 and t.pu_zone_key == 132 and t.trip_duration_min == 20.0
    r = revenue_fact.build(silver, "yellow").first()
    assert r.is_airport_trip is True  # zona 132 = JFK
    assert revenue_fact.build(silver, "fhv") is None


def test_zone_fact_counts_pickups_and_dropoffs(spark):
    silver = standardize(yellow_df(spark, [yellow_row(), yellow_row(fare_amount=20.0)]), "yellow", MONTH)
    z = {(r.zone_key, r.hour_of_day): r for r in zone_fact.build(silver, "yellow", MONTH).collect()}
    assert z[(132, 8)].pickup_count == 2 and z[(132, 8)].net_supply == -2
    assert z[(236, 8)].dropoff_count == 2 and z[(236, 8)].net_supply == 2
